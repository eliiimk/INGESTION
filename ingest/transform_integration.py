"""staging.github_issues_raw -> integration.github_issues (rejouable sans effet)."""
from dotenv import load_dotenv

from ingest.db import connect

# On garde la dernière version de chaque issue, puis MERGE :
# - nouvelle clé  -> INSERT
# - clé connue    -> UPDATE seulement si le contenu a changé (hash différent)
# Relancé sans nouveauté dans le staging : 0 ligne touchée.
MERGE = """
MERGE INTO github_issues t
USING (
  SELECT * FROM (
    SELECT TO_NUMBER(r.external_id)                                        AS issue_id,
           JSON_VALUE(r.payload, '$.number'      RETURNING NUMBER)         AS issue_number,
           JSON_VALUE(r.payload, '$.title'       RETURNING VARCHAR2(1000)) AS title,
           JSON_VALUE(r.payload, '$.state'       RETURNING VARCHAR2(10))   AS state,
           CASE WHEN JSON_EXISTS(r.payload, '$.pull_request') THEN 1 ELSE 0 END AS is_pull_request,
           JSON_VALUE(r.payload, '$.user.login'  RETURNING VARCHAR2(200))  AS author,
           JSON_VALUE(r.payload, '$.comments'    RETURNING NUMBER)         AS comments_count,
           FROM_TZ(TO_TIMESTAMP(JSON_VALUE(r.payload, '$.created_at'),
                   'YYYY-MM-DD"T"HH24:MI:SS"Z"'), 'UTC')                   AS created_at,
           FROM_TZ(TO_TIMESTAMP(JSON_VALUE(r.payload, '$.updated_at'),
                   'YYYY-MM-DD"T"HH24:MI:SS"Z"'), 'UTC')                   AS updated_at,
           FROM_TZ(TO_TIMESTAMP(JSON_VALUE(r.payload, '$.closed_at'),
                   'YYYY-MM-DD"T"HH24:MI:SS"Z"'), 'UTC')                   AS closed_at,
           r.payload_hash                                                  AS payload_hash,
           ROW_NUMBER() OVER (
             PARTITION BY r.external_id
             ORDER BY JSON_VALUE(r.payload, '$.updated_at') DESC,
                      r.ingested_at DESC, r.id DESC)                       AS rn
    FROM staging.github_issues_raw r
    WHERE r.source = 'github_issues'
  ) WHERE rn = 1
) s
ON (t.issue_id = s.issue_id)
WHEN MATCHED THEN UPDATE SET
     t.issue_number = s.issue_number, t.title = s.title, t.state = s.state,
     t.is_pull_request = s.is_pull_request, t.author = s.author,
     t.comments_count = s.comments_count, t.created_at = s.created_at,
     t.updated_at = s.updated_at, t.closed_at = s.closed_at,
     t.payload_hash = s.payload_hash, t.loaded_at = SYSTIMESTAMP
   WHERE t.payload_hash <> s.payload_hash
WHEN NOT MATCHED THEN INSERT
     (issue_id, issue_number, title, state, is_pull_request, author,
      comments_count, created_at, updated_at, closed_at, payload_hash)
   VALUES
     (s.issue_id, s.issue_number, s.title, s.state, s.is_pull_request, s.author,
      s.comments_count, s.created_at, s.updated_at, s.closed_at, s.payload_hash)
"""


def main() -> None:
    load_dotenv()
    conn = connect("INT")
    try:
        cur = conn.cursor()
        cur.execute(MERGE)
        touchees = cur.rowcount
        conn.commit()
        cur.execute("SELECT COUNT(*) FROM github_issues")
        total = cur.fetchone()[0]
    finally:
        conn.close()
    print(f"{touchees} lignes insérées ou mises à jour ; integration.github_issues : {total} lignes")


if __name__ == "__main__":
    main()