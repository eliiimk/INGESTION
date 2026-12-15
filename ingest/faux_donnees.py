"""Démonstration : cinq fausses issues, chacune cassant une règle, passent par le filtre."""
import uuid

from dotenv import load_dotenv

from ingest.db import connect
from ingest.store import store, store_rejets
from ingest.validate import partitionner

BON = {"state": "open", "created_at": "2026-01-01T10:00:00Z", "title": "faux"}
FAUX = [
    {**BON, "state": "open"},                                 # id manquant (R1)
    {**BON, "id": -1, "state": "en_cours"},                   # state interdit (R2)
    {**BON, "id": -2, "created_at": "01/02/2026"},            # mauvais format de date (R3)
    {**BON, "id": -3, "title": "   "},                        # titre vide (R4)
    {"id": "abc", "state": None, "created_at": None},         # plusieurs règles à la fois
]


def main() -> None:
    load_dotenv()
    run_id = "demo-" + uuid.uuid4().hex[:8]
    valides, rejets = partitionner(FAUX)
    conn = connect()
    try:
        cur = conn.cursor()
        store(cur, "github_issues_raw", valides, "github_issues", "demo", run_id, key="id")
        n = store_rejets(cur, "github_issues_rejets", rejets, "github_issues", run_id)
        conn.commit()
    finally:
        conn.close()
    print(f"{len(valides)} valides, {n} rejetées (run {run_id})")
    for item, raison in rejets:
        print(" -", raison)


if __name__ == "__main__":
    main()