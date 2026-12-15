"""Connexion Oracle et checkpoints. Le commit revient à l'appelant."""
import os

import oracledb


def connect(prefix: str = "DB"):
    """prefix DB = staging ; INT = integration ; MART = mart (variables du .env)."""
    return oracledb.connect(
        user=os.environ[f"{prefix}_USER"],
        password=os.environ[f"{prefix}_PASSWORD"],
        dsn=os.environ["DB_DSN"],
    )


def get_checkpoint(cur, connector: str) -> str | None:
    cur.execute("SELECT cursor_value FROM checkpoints WHERE connector = :1",
                [connector])
    row = cur.fetchone()
    return row[0] if row else None


def set_checkpoint(cur, connector: str, cursor_value: str | None) -> None:
    """None = repartir de zéro au prochain run."""
    cur.execute(
        """MERGE INTO checkpoints c
           USING (SELECT :1 AS connector, :2 AS cursor_value FROM dual) s
           ON (c.connector = s.connector)
           WHEN MATCHED THEN UPDATE
                SET c.cursor_value = s.cursor_value, c.updated_at = SYSTIMESTAMP
           WHEN NOT MATCHED THEN INSERT (connector, cursor_value)
                VALUES (s.connector, s.cursor_value)""",
        [connector, cursor_value],
    )