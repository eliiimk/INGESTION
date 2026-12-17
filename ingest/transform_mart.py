"""integration.github_issues -> mart.issues_ouvertes_par_semaine (rejouable sans effet)."""
from dotenv import load_dotenv

from ingest.db import connect

# Recalcul complet depuis integration, puis MERGE :
# - semaine nouvelle -> INSERT
# - semaine connue   -> UPDATE seulement si un des deux compteurs a changé
# Relancé sans nouveauté en integration : 0 ligne touchée.
MERGE = """
MERGE INTO issues_ouvertes_par_semaine t
USING (
  SELECT TRUNC(CAST(created_at AT TIME ZONE 'UTC' AS DATE), 'IW')  AS semaine_debut,
         SUM(CASE WHEN state = 'open' THEN 1 ELSE 0 END)           AS nb_issues_ouvertes,
         COUNT(*)                                                  AS nb_lignes_source
  FROM integration.github_issues
  WHERE is_pull_request = 0
  GROUP BY TRUNC(CAST(created_at AT TIME ZONE 'UTC' AS DATE), 'IW')
) s
ON (t.semaine_debut = s.semaine_debut)
WHEN MATCHED THEN UPDATE SET
     t.nb_issues_ouvertes = s.nb_issues_ouvertes,
     t.nb_lignes_source   = s.nb_lignes_source,
     t.calcule_le         = SYSTIMESTAMP
   WHERE t.nb_issues_ouvertes <> s.nb_issues_ouvertes
      OR t.nb_lignes_source   <> s.nb_lignes_source
WHEN NOT MATCHED THEN INSERT
     (semaine_debut, nb_issues_ouvertes, nb_lignes_source)
   VALUES
     (s.semaine_debut, s.nb_issues_ouvertes, s.nb_lignes_source)
"""


def main() -> None:
    load_dotenv()
    conn = connect("MART")
    try:
        cur = conn.cursor()
        cur.execute(MERGE)
        touchees = cur.rowcount
        conn.commit()
        cur.execute("SELECT COUNT(*), NVL(SUM(nb_lignes_source), 0) FROM issues_ouvertes_par_semaine")
        semaines, lignes = cur.fetchone()
    finally:
        conn.close()
    print(f"{touchees} lignes insérées ou mises à jour ; mart : {semaines} semaines, "
          f"calculées sur {lignes} lignes d'integration")


if __name__ == "__main__":
    main()