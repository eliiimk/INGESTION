"""pipeline_<source> — orchestration quotidienne du pipeline (TP 4).

Graphe :
    oracle_disponible -> extraire -> valider -> charger_staging
                      -> y_a_t_il_des_donnees ? -> transformer_integration -> construire_mart -> rapport
                                                 -> rien_a_charger            -> rapport
"""

import json
import logging
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Variable, dag, task

log = logging.getLogger(__name__)

DATA_DIR = Path("/opt/airflow/data")
REPO_DIR = Path("/opt/airflow/m1-ingestion")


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
    dag_id="pipeline_<source>",  # TODO: remplacer <source> par le nom de ta source
    description="Pipeline TP 4 orchestré par intervalle logique",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=default_args,
    tags=["m1", "tp4"],
)
def pipeline_source():

    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def oracle_disponible() -> bool:
        """Vérifie que la base Oracle répond avant de lancer l'extraction."""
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
    def sources_a_traiter() -> list[dict]:
        """Lit la configuration des sources depuis une Variable Airflow JSON."""
        # TODO: remplacer '<source>_config' par le nom de ta Variable dans Airflow
        config = Variable.get("<source>_config", deserialize_json=True, default_var=[])
        if isinstance(config, list):
            return config
        if isinstance(config, dict):
            return [{"name": k, "params": v} for k, v in config.items()]
        return []

    @task
    def extraire(source_cfg: dict, **context) -> str:
        """Extrait les données pour l'intervalle [data_interval_start, data_interval_end)."""
        if str(Variable.get("simulate_failure", default_var="false")).lower() == "true":
            raise RuntimeError("Panne simulée (Variable simulate_failure=true)")

        start = context["data_interval_start"]
        end = context["data_interval_end"]
        jour = start.date().isoformat()

        # TODO: appeler ici ta fonction orchestrable (ex. fetch_between(start, end) ou connecteur API)
        # items = ...
        items = []

        out = DATA_DIR / "pipeline_<source>" / jour / f"{source_cfg.get('name', 'source')}.raw.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(items, default=str), encoding="utf-8")
        log.info("Extraction %s [%s -> %s] : %d éléments", source_cfg, start, end, len(items))
        return str(out)

    @task
    def valider(raw_path: str) -> dict:
        """Valide les données extraites et sépare valides / rejets."""
        # TODO: appeler ta fonction de validation dans ingest/ ou transform/
        items = json.loads(Path(raw_path).read_text(encoding="utf-8"))
        valid = items
        rejects = []

        base = raw_path.removesuffix(".raw.json")
        valid_path = f"{base}.valid.json"
        rejects_path = f"{base}.rejects.json"
        Path(valid_path).write_text(json.dumps(valid, default=str), encoding="utf-8")
        Path(rejects_path).write_text(json.dumps(rejects, default=str), encoding="utf-8")
        return {
            "valid": valid_path,
            "rejects": rejects_path,
            "n_valid": len(valid),
            "n_rejects": len(rejects),
        }

    @task
    def charger_staging(resultats: list[dict], **context) -> dict:
        """Charge les données valides et les rejets en staging de façon idempotente."""
        run_id = context["run_id"]
        total = {"inseres": 0, "doublons": 0, "rejetes": 0}

        # TODO: appeler ici ta fonction de chargement staging avec run_id et clé métier/MERGE
        for r in resultats:
            total["rejetes"] += r.get("n_rejects", 0)

        log.info("Staging run=%s : %s", run_id, total)
        return total

    @task.branch
    def y_a_t_il_des_donnees(total: dict) -> str:
        """Bifurque vers la transformation uniquement s'il y a des lignes insérées."""
        return "transformer_integration" if total.get("inseres", 0) > 0 else "rien_a_charger"

    @task
    def transformer_integration() -> int:
        """Exécute la transformation vers la couche integration."""
        # TODO: appeler ta fonction/script SQL d'integration
        # from transform.run import run
        # return run("integration", str(REPO_DIR / "transform/integration_<source>.sql"))
        return 0

    @task
    def construire_mart() -> int:
        """Construit la couche mart."""
        # TODO: appeler ta fonction/script SQL de mart
        # from transform.run import run
        # return run("mart", str(REPO_DIR / "transform/mart_<source>.sql"))
        return 0

    rien_a_charger = EmptyOperator(task_id="rien_a_charger")

    @task(trigger_rule="none_failed_min_one_success")
    def rapport(total: dict, **context):
        """Affiche le rapport final quelle que soit la branche empruntée."""
        log.info(
            "run=%s, intervalle=%s -> %s : %s",
            context["run_id"],
            context["data_interval_start"],
            context["data_interval_end"],
            total,
        )

    ok = oracle_disponible()
    bruts = extraire.expand(source_cfg=sources_a_traiter())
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


pipeline_source()