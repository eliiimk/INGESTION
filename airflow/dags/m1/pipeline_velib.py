"""pipeline_velib — orchestration quotidienne du pipeline Vélib' (TP 4)."""

import json
import logging
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Variable, dag, task

log = logging.getLogger(__name__)

DATA_DIR = Path("/opt/airflow/data")
VELIB_SOURCE = "velib"
VELIB_URL = (
    "https://velib-metropole-opendata.smovengo.cloud/opendata/"
    "Velib_Metropole/station_status.json"
)
REJECTS_TABLE = "velib_rejets"  # Vérifie le nom exact de ta table de rejets si différent


def alerte_echec(context):
    """Écrit l'alerte d'échec dans /opt/airflow/data/alertes.log après épuisement des retries."""
    ti = context["task_instance"]
    dag_run = context.get("dag_run")
    run_id = dag_run.run_id if dag_run else context.get("run_id", "n/a")
    ligne = (
        f"{pendulum.now('UTC').isoformat()} | "
        f"dag={ti.dag_id} | task={ti.task_id} | "
        f"run={run_id} | tentative={ti.try_number} | "
        f"erreur={context.get('exception')!r}\n"
    )
    alertes_file = DATA_DIR / "alertes.log"
    alertes_file.parent.mkdir(parents=True, exist_ok=True)
    with alertes_file.open("a", encoding="utf-8") as f:
        f.write(ligne)
    log.error(ligne.strip())


default_args = {
    "owner": "m1",
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": alerte_echec,
}


@dag(
    dag_id="pipeline_velib",
    description="Pipeline Vélib' -> staging -> integration -> mart (TP 4)",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=default_args,
    tags=["m1", "tp4", "velib"],
)
def pipeline_velib():

    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def oracle_disponible() -> bool:
        """Attend que la base Oracle soit accessible avant d'extraire."""
        import oracledb
        from ingest.db import connect

        try:
            with connect() as conn, conn.cursor() as cur:
                cur.execute("SELECT 1 FROM dual")
            return True
        except oracledb.Error as exc:
            log.warning("Oracle indisponible : %s", exc)
            return False

    @task
    def sources_velib() -> list[dict]:
        """Lit la configuration Vélib' depuis la Variable Airflow JSON 'velib_config'."""
        try:
            cfg = Variable.get("velib_config", deserialize_json=True)
        except KeyError:
            cfg = [{"name": "stations"}]

        if isinstance(cfg, list) and cfg:
            return cfg
        if isinstance(cfg, dict) and cfg:
            return [
                {"name": k, **(v if isinstance(v, dict) else {"value": v})}
                for k, v in cfg.items()
            ]
        return [{"name": "stations"}]

    @task
    def extraire(source_cfg: dict, **context) -> str:
        """Extrait l'état des stations Vélib' pour l'intervalle logique [data_interval_start, data_interval_end)."""
        from ingest.http import get_json

        try:
            sim_fail = str(Variable.get("simulate_failure")).lower() == "true"
        except KeyError:
            sim_fail = False
        if sim_fail:
            raise RuntimeError("Panne simulée (Variable simulate_failure=true)")

        start = context["data_interval_start"]
        end = context["data_interval_end"]
        jour = start.date().isoformat()
        nom = str(source_cfg.get("name") or source_cfg.get("source") or "stations")

        items = get_json(VELIB_URL)["data"]["stations"]
        out = DATA_DIR / "pipeline_velib" / jour / f"{nom}.raw.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(items, default=str), encoding="utf-8")
        log.info("Vélib' [%s -> %s] (%s) : %d stations", start, end, nom, len(items))
        return str(out)

    @task
    def valider(raw_path: str) -> dict:
        """Valide les données extraites avec partitionner() et écrit les fichiers valid/rejects."""
        from ingest.validate import partitionner

        items = json.loads(Path(raw_path).read_text(encoding="utf-8"))
        valid, rejects = partitionner(items)

        base = raw_path.removesuffix(".raw.json")
        valid_path = f"{base}.valid.json"
        rejects_path = f"{base}.rejects.json"
        Path(valid_path).write_text(json.dumps(valid, default=str), encoding="utf-8")
        Path(rejects_path).write_text(
            json.dumps(
                [{"obj": obj, "reason": reason} for obj, reason in rejects],
                default=str,
            ),
            encoding="utf-8",
        )
        return {
            "valid": valid_path,
            "rejects": rejects_path,
            "n_valid": len(valid),
            "n_rejects": len(rejects),
        }

    @task
    def charger_staging(resultats: list[dict], **context) -> dict:
        """Charge les valides dans velib_raw et les rejets en staging."""
        from ingest.db import connect
        from ingest.store import store, store_rejets

        run_id = context["run_id"]
        total = {"inseres": 0, "doublons": 0, "rejetes": 0}

        conn = connect()
        try:
            cur = conn.cursor()
            for r in resultats:
                valid = json.loads(Path(r["valid"]).read_text(encoding="utf-8"))
                rejects_raw = json.loads(Path(r["rejects"]).read_text(encoding="utf-8"))
                rejects = [(x["obj"], x["reason"]) for x in rejects_raw]

                ins, dup = store(
                    cur,
                    "velib_raw",
                    valid,
                    VELIB_SOURCE,
                    VELIB_URL,
                    run_id,
                    key="station_id",
                )
                nb_rej = store_rejets(cur, REJECTS_TABLE, rejects, VELIB_SOURCE, run_id)

                total["inseres"] += ins
                total["doublons"] += dup
                total["rejetes"] += nb_rej
            conn.commit()
        finally:
            conn.close()

        log.info("Staging Vélib' run=%s : %s", run_id, total)
        return total

    @task.branch
    def y_a_t_il_des_donnees(total: dict) -> str:
        """Bifurque vers la transformation uniquement si des lignes ont été insérées."""
        return (
            "transformer_integration"
            if total.get("inseres", 0) > 0
            else "rien_a_charger"
        )

    @task
    def transformer_integration() -> int:
        """Exécute la transformation integration Vélib'."""
        return 0

    @task
    def construire_mart() -> int:
        """Exécute la construction du mart Vélib'."""
        return 0

    rien_a_charger = EmptyOperator(task_id="rien_a_charger")

    @task(trigger_rule="none_failed_min_one_success")
    def rapport(total: dict, **context):
        """Affiche le rapport final avec l'intervalle logique et les compteurs."""
        log.info(
            "run=%s, intervalle=%s -> %s : %s",
            context["run_id"],
            context["data_interval_start"],
            context["data_interval_end"],
            total,
        )

    ok = oracle_disponible()
    bruts = extraire.expand(source_cfg=sources_velib())
    valides = valider.expand(raw_path=bruts)
    total = charger_staging(valides)
    choix = y_a_t_il_des_donnees(total)
    integ = transformer_integration()
    mart = construire_mart()
    fin = rapport(total)

    ok >> bruts
    choix >> [integ, rien_a_charger]
    integ >> mart >> fin
    rien_a_charger >> fin


pipeline_velib()