"""Insertion en staging. Ne connaît pas l'API. Le commit revient à l'appelant."""
import hashlib
import json

import oracledb

SQL = """INSERT INTO velib_raw
         (source, endpoint, external_id, run_id, payload, payload_hash)
         VALUES (:1, :2, :3, :4, :5, :6)"""


def store(cur, items: list[dict], source: str, endpoint: str,
          run_id: str) -> tuple[int, int]:
    inserees, doublons = 0, 0
    for item in items:
        raw = json.dumps(item, sort_keys=True)
        payload_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        try:
            cur.execute(SQL, [source, endpoint, str(item["station_id"]),
                              run_id, raw, payload_hash])
            inserees += 1
        except oracledb.IntegrityError as e:
            if e.args[0].code != 1:  # ORA-00001 : doublon
                raise
            doublons += 1
    return inserees, doublons