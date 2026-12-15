"""Insertion en staging. Ne connaît pas l'API. Le commit revient à l'appelant."""
import hashlib
import json

import oracledb


def store(cur, table: str, items: list[dict], source: str, endpoint: str,
          run_id: str, key: str) -> tuple[int, int]:
    """`table` et `key` viennent du code, jamais de l'extérieur."""
    sql = f"""INSERT INTO {table}
              (source, endpoint, external_id, run_id, payload, payload_hash)
              VALUES (:1, :2, :3, :4, :5, :6)"""
    inserees, doublons = 0, 0
    for item in items:
        raw = json.dumps(item, sort_keys=True)
        payload_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        try:
            cur.execute(sql, [source, endpoint, str(item[key]), run_id,
                              raw, payload_hash])
            inserees += 1
        except oracledb.IntegrityError as e:
            if e.args[0].code != 1:  # ORA-00001 : doublon
                raise
            doublons += 1
    return inserees, doublons


def store_rejets(cur, table: str, rejets: list[tuple[dict, str]],
                 source: str, run_id: str) -> int:
    sql = f"""INSERT INTO {table} (source, external_id, run_id, reason, payload)
              VALUES (:1, :2, :3, :4, :5)"""
    for item, raison in rejets:
        ext = item.get("id")
        cur.execute(sql, [source, None if ext is None else str(ext), run_id,
                          raison, json.dumps(item, default=str)])
    return len(rejets)