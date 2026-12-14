"""Connexion Oracle (les checkpoints viendront ici)."""
import os

import oracledb


def connect():
    return oracledb.connect(
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        dsn=os.environ["DB_DSN"],
    )