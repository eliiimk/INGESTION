"""pipeline_github — orchestration quotidienne du pipeline GitHub (TP 4).

Graphe :
    oracle_disponible -> extraire -> valider -> charger_staging
                      -> y_a_t_il_des_donnees ? -> transformer_integration -> construire_mart -> rapport
                                                 -> rien_a_charger            -> rapport
"""

import json
import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Variable, dag, task

log = logging.getLogger(__name__)

DATA_DIR = Path("/opt/airflow/data")
GITHUB_SOURCE = "github_issues"
STAGING_TABLE = "github_issues_raw"
REJECTS_TABLE = "rejets"  # Vérifie le nom exact de ta table de rejets si différent


def alerte_echec(context):
    """Écrit une ligne dans /opt/airflow/data/alertes.log après épuisement des retries."""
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
    dag_id="pipeline_github",
    description="GitHub -> staging -> integration -> mart, une fois par jour (TP 4)",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=default_args,
    tags=["m1", "tp4", "github"],
)
def pipeline_github():

    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def oracle_disponible() -> bool:
        """Attend que la base Oracle soit accessible avant de lancer l'extraction."""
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
    def sources_github() -> list[dict]:
        """Lit la liste des dépôts/sources depuis la Variable Airflow JSON 'github_config'."""
        try:
            cfg = Variable.get("github_config", deserialize_json=True)
        except KeyError:
            cfg = [{"repo": "apache/airflow"}]

        if isinstance(cfg, list) and cfg:
            return [
                item if isinstance(item, dict) else {"repo": str(item)} for item in cfg
            ]
        if isinstance(cfg, dict) and cfg:
            return [
                {"repo": k, **(v if isinstance(v, dict) else {})}
                for k, v in cfg.items()
            ]
        return [{"repo": "apache/airflow"}]

    @task
    def extraire(source_cfg: dict, **context) -> dict:
        """Extrait les données GitHub pour l'intervalle logique [data_interval_start, data_interval_end)."""
        from ingest.http import get_json
        from ingest.ingest_github import fetch_between

        try:
            sim_fail = str(Variable.get("simulate_failure")).lower() == "true"
        except KeyError:
            sim_fail = False
        if sim_fail:
            raise RuntimeError("Panne simulée (Variable simulate_failure=true)")

        start = context["data_interval_start"]
        end = context["data_interval_end"]
        repo = source_cfg["repo"]
        token = os.getenv("GITHUB_TOKEN")

        items = fetch_between(start, end, repo=repo, get_json_fn=get_json, token=token)

        jour = start.date().isoformat()
        safe_repo = repo.replace("/", "__")
        out = DATA_DIR / "pipeline_github" / jour / f"{safe_repo}.raw.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(items, default=str), encoding="utf-8")

        endpoint = f"https://api.github.com/repos/{repo}/issues"
        log.info("GitHub %s [%s -> %s] : %d éléments", repo, start, end, len(items))
        return {"raw_path": str(out), "endpoint": endpoint, "repo": repo}

    @task
    def valider(meta: dict) -> dict:
        """Valide les données brutes avec partitionner() et écrit les fichiers valid/rejects."""
        from ingest.validate import partitionner

        items = json.loads(Path(meta["raw_path"]).read_text(encoding="utf-8"))
        valid, rejects = partitionner(items)

        base = meta["raw_path"].removesuffix(".raw.json")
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
            "endpoint": meta["endpoint"],
            "n_valid": len(valid),
            "n_rejects": len(rejects),
        }

    @task
    def charger_staging(resultats: list[dict], **context) -> dict:
        """Charge les valides et les rejets en staging de façon idempotente."""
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
                    STAGING_TABLE,
                    valid,
                    GITHUB_SOURCE,
                    r["endpoint"],
                    run_id,
                    key="id",
                )
                nb_rej = store_rejets(cur, REJECTS_TABLE, rejects, GITHUB_SOURCE, run_id)

                total["inseres"] += ins
                total["doublons"] += dup
                total["rejetes"] += nb_rej
            conn.commit()
        finally:
            conn.close()

        log.info("Staging GitHub run=%s : %s", run_id, total)
        return total

    @task.branch
    def y_a_t_il_des_donnees(total: dict) -> str:
        """Bifurque vers la transformation uniquement s'il y a des lignes insérées."""
        return (
            "transformer_integration"
            if total.get("inseres", 0) > 0
            else "rien_a_charger"
        )

    @task
    def transformer_integration() -> int:
        """Exécute le MERGE idempotent vers integration.github_issues."""
        from ingest.db import connect
        from ingest.transform_integration import MERGE

        conn = connect("INT")
        try:
            cur = conn.cursor()
            cur.execute(MERGE)
            touchees = cur.rowcount
            conn.commit()
        finally:
            conn.close()

        log.info("Integration : %d lignes insérées ou mises à jour", touchees)
        return touchees

    @task
    def construire_mart() -> int:
        """Exécute le MERGE idempotent vers mart.issues_ouvertes_par_semaine."""
        from ingest.db import connect
        from ingest.transform_mart import MERGE

        conn = connect("MART")
        try:
            cur = conn.cursor()
            cur.execute(MERGE)
            touchees = cur.rowcount
            conn.commit()
        finally:
            conn.close()

        log.info("Mart : %d lignes insérées ou mises à jour", touchees)
        return touchees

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
    bruts = extraire.expand(source_cfg=sources_github())
    valides = valider.expand(meta=bruts)
    total = charger_staging(valides)
    choix = y_a_t_il_des_donnees(total)
    integ = transformer_integration()
    mart = construire_mart()
    fin = rapport(total)

    ok >> bruts
    choix >> [integ, rien_a_charger]
    integ >> mart >> fin
    rien_a_charger >> fin


pipeline_github()