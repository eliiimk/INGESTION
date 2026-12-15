"""Assemble HTTP, base et insertion (Vélib : pas de pagination)."""
import uuid

from dotenv import load_dotenv

from ingest.db import connect
from ingest.http import get_json
from ingest.store import store

SOURCE = "velib"
URL = ("https://velib-metropole-opendata.smovengo.cloud/opendata/"
       "Velib_Metropole/station_status.json")


def main() -> None:
    load_dotenv()
    run_id = uuid.uuid4().hex
    items = get_json(URL)["data"]["stations"]
    conn = connect()
    try:
        inserees, doublons = store(conn.cursor(), "velib_raw", items,
                                   SOURCE, URL, run_id, key="station_id")
        conn.commit()
    finally:
        conn.close()
    print(f"run {run_id} : {inserees} insérées, {doublons} doublons")


if __name__ == "__main__":
    main()