"""Issues GitHub paginées : insérer, commiter, checkpointer, puis page suivante."""
import os
import sys
import uuid

from dotenv import load_dotenv

from ingest.db import connect, get_checkpoint, set_checkpoint
from ingest.http import get_with_retry
from ingest.store import store, store_rejets
from ingest.validate import partitionner

SOURCE = "github_issues"
TABLE = "github_issues_raw"
TABLE_REJETS = "github_issues_rejets"


def main(repo: str) -> None:
    load_dotenv()
    headers = {"Accept": "application/vnd.github+json",
               "Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}"}
    start = f"https://api.github.com/repos/{repo}/issues?state=all&per_page=100"
    run_id = uuid.uuid4().hex
    total_ins, total_dbl, total_rej, page = 0, 0, 0, 0

    conn = connect()
    try:
        cur = conn.cursor()
        url = get_checkpoint(cur, SOURCE) or start
        if url != start:
            print(f"reprise depuis le checkpoint : {url}")
        while url:
            resp = get_with_retry(url, headers=headers)
            items = resp.json()
            valides, rejets = partitionner(items)
            ins, dbl = store(cur, TABLE, valides, SOURCE, url, run_id, key="id")
            rej = store_rejets(cur, TABLE_REJETS, rejets, SOURCE, run_id)
            conn.commit()                        # 1. les données
            url_suivante = resp.links.get("next", {}).get("url")
            set_checkpoint(cur, SOURCE, url_suivante)
            conn.commit()                        # 2. puis le checkpoint
            page += 1
            total_ins += ins
            total_dbl += dbl
            total_rej += rej
            quota = resp.headers.get("X-RateLimit-Remaining", "?")
            print(f"page {page} : {url} | {len(items)} objets | "
                  f"{ins} insérées, {dbl} doublons, {rej} rejetées | quota restant {quota}")
            url = url_suivante                   # None = fin : checkpoint remis à zéro
    finally:
        conn.close()
    print(f"run {run_id} : {total_ins} insérées, {total_dbl} doublons, "
          f"{total_rej} rejetées")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "apache/airflow")