# TP1 : Staging et ingestion (Vélib')

**Nom :** ELI  MOKTAR
**Dépôt du squelette SQL :** https://github.com/eliiimk/SQL-

## API choisie

- URL : https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json
- La liste d'objets est sous `data.stations`.
- Le champ qui identifie une station est `station_id`.

## Commandes

Appliquer le squelette (SQL Developer, connexion `oracle-free-staging`, F5) :
`sql/001_init_staging.sql` (dans le dépôt SQL-)

Lancer le script :
```
source .venv/bin/activate
python ingest_velib.py
```

## Frontières du schéma (2.3)

| Connexion | Requête | Résultat |
|---|---|---|
| oracle-free-staging | `SELECT count(*) FROM velib_raw;` | 0 |
| oracle-free-admin | `SELECT count(*) FROM staging.velib_raw;` | 0 |
| oracle-free-integration | `SELECT count(*) FROM staging.velib_raw;` | ORA-00942: Table ou vue "STAGING"."VELIB_RAW" inexistante |

## Trois lancements

```
run cda0307fa60444aebec45d70192e01bd : 1525 insérées, 0 doublons
run 311882faaca942eab493caadc07bd593 : 0 insérées, 1525 doublons
run 1ea4e12792694bacaaec1db60fea325d : 0 insérées, 1525 doublons
```

Les deux lancements immédiats n'insèrent rien : l'API n'avait pas changé entre-temps. Si elle avait changé, quelques lignes nouvelles auraient été normales (même station, contenu différent, donc hash différent).

## Requête GROUP BY (après la panne et la reprise)

```sql
SELECT run_id, count(*) AS lignes, min(ingested_at) AS debut
FROM velib_raw GROUP BY run_id ORDER BY debut;
```

| RUN_ID | LIGNES | DEBUT |
|---|---|---|
| cda0307fa60444aebec45d70192e01bd | 1525 | 05/12/26 16:15:22 |
| 3e14a5eec315462b8fb2d6c75efeca69 | 507 | 05/12/26 16:19:54 |

Total : 2032 lignes. Aucun `external_id` nul (`SELECT count(*) ... WHERE external_id IS NULL` renvoie 0).
Après la panne, le run suivant a donné 507 insérées et 1018 doublons (507 + 1018 = 1525) : quelques minutes s'étaient écoulées, 507 stations avaient changé d'état, donc le staging les a accumulées. C'est voulu.

## Partie 3.2 : panne

- **Le script a-t-il planté ?** Oui : `requests.exceptions.HTTPError: 404 Client Error`, levée dans `fetch()` par `raise_for_status()`, avant tout accès à la base.
- **Qu'y a-t-il dans la base pour ce run_id ?** Rien : `store()` n'a jamais été appelé, aucune connexion Oracle n'a été ouverte.
- **Que ferais-je demain matin ?** Lire la trace (fonction, code HTTP, URL), ouvrir l'URL dans le navigateur pour savoir si l'API a changé ou est en panne, corriger, puis relancer. La relance est sans risque grâce à la contrainte UNIQUE.
- Après remise de la bonne URL, le total est passé de 1525 à 2032 : exactement les lignes nouvelles, rien de perdu ni de dupliqué.



## Les Commandes de lancement 
pip install -r requirements.txt
python -m ingest.ingest_velib