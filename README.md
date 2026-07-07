# Observatoire Arxiv - Pipeline Dagster

Le but est de stocker des articles scientifiques Arxiv afin de constituer une base de connaissance
a destination des etudiants, avec des relations entre articles (contradictoire, complete, explore...).
Les questions metier : quelle est la tendance des publications, quelles categories sont les plus presentes ?

## 1. Document de conception

### Architecture medallion

```mermaid
flowchart LR
    A[API Arxiv] -->|"PDF + metadonnees JSON"| B[("bronze<br/>SeaweedFS S3")]
    B --> R{"5 regles<br/>qualite"}
    R -->|valide| S[("silver<br/>Parquet partitionne<br/>par published_date")]
    R -->|"rejet + motif"| Q[("quarantine<br/>Parquet partitionne<br/>par motif")]
    S --> G[("gold<br/>PostgreSQL<br/>schema en etoile")]
    G --> M["Metabase<br/>dashboards"]
```

| Couche | Stockage | Format | Contenu |
|---|---|---|---|
| bronze | SeaweedFS `s3://bronze/arxiv/<categorie>/` | JSON + PDF bruts | 1 objet metadonnees + 1 PDF par article et par categorie |
| silver | SeaweedFS `s3://silver/arxiv/published_date=YYYY-MM-DD/` | Parquet | Articles valides, dedupliques, normalises |
| quarantine | SeaweedFS `s3://quarantine/arxiv/motif=<regle>/` | Parquet | Articles rejetes, avec motif et horodatage |
| gold | PostgreSQL `warehouse` | Tables relationnelles | Schema en etoile pour l'analyse |

### Les 5 regles de qualite (bronze -> silver)

| Regle | Implementation | Sort du rejet |
|---|---|---|
| Completude | Tous les champs requis presents et non vides (id, titre, resume, auteurs, dates, categories) | Quarantaine, motif `completude` |
| Exactitude | Id conforme au format Arxiv, dates ISO parsables | Quarantaine, motif `exactitude` |
| Coherence | published <= updated ; texte normalise ; categorie primaire presente dans la liste | Quarantaine, motif `coherence` (ou reparation) |
| Fraicheur | Article publie il y a moins de 365 jours (configurable) | Quarantaine, motif `fraicheur` |
| Unicite | Deduplication par id (un article multi-categories est duplique en bronze), version la plus recente conservee | Suppression silencieuse (doublon normal, pas une mauvaise donnee) |

Chaque regle est aussi verifiee a posteriori par un asset check Dagster sur la couche silver
(onglet "Checks" de l'asset `arxiv_papers_silver` dans l'UI).

### Modele de l'entrepot (gold)

```mermaid
erDiagram
    dim_article ||--o{ fait_publication : ""
    dim_categorie ||--o{ fait_publication : ""
    dim_date ||--o{ fait_publication : ""
    dim_article ||--o{ pont_article_auteur : ""
    dim_auteur ||--o{ pont_article_auteur : ""
    dim_article ||--o{ fait_relation_article : "source / cible"

    dim_article {
        text article_id PK
        int version
        text titre
        text resume
        timestamptz published_ts
    }
    dim_categorie {
        text code PK
        text archive
        text libelle
    }
    dim_auteur {
        int auteur_id PK
        text nom
    }
    dim_date {
        date date PK
        int semaine
        int mois
        int annee
    }
    fait_publication {
        text article_id FK
        text code_categorie FK
        date date_publication FK
        bool est_primaire
    }
    pont_article_auteur {
        text article_id FK
        int auteur_id FK
        int rang
    }
    fait_relation_article {
        text article_source FK
        text article_cible FK
        text type_relation
        real score
    }
```

Choix de conception :
- Grain de `fait_publication` = article x categorie, avec flag `est_primaire` : les questions
  "categories les plus presentes" et "tendances" se resolvent par simple count.
- `fait_relation_article` porte les relations de la base de connaissance
  (contradit / complete / explore), avec score et methode pour tracer leur inference.
  Elle est creee vide et sera alimentee par un traitement dedie.
- Le schema est cree par [init.sql](init.sql) au premier demarrage du conteneur Postgres.

## 2. Demarrage (formateur)

Prerequis : Docker avec Compose.

```bash
docker compose up -d --build
```

| Service | URL / acces |
|---|---|
| Dagster UI | http://localhost:3000 |
| Metabase | http://localhost:3001 (connexion entrepot : hote `postgres`, base `warehouse`, user/mdp `warehouse`/`warehouse`) |
| SeaweedFS S3 | http://localhost:8333 (cles `dagster` / `dagster-secret-key`, voir [s3.json](s3.json)) |
| SeaweedFS filer | http://localhost:8888 |
| PostgreSQL | `psql -h localhost -U warehouse -d warehouse` (mdp `warehouse`) |

Lancer le pipeline : dans l'UI Dagster, Assets > tout selectionner > Materialize.
L'asset bronze accepte une config `max_results_par_categorie` (defaut 100) ; pour une demo rapide,
ouvrir le launchpad et la passer a 2 (environ 2 minutes au lieu de plus d'une heure de telechargement de PDF).

En ligne de commande :

```bash
docker compose exec dagster uv run dg launch --assets arxiv_papers_bronze \
  --config-json '{"ops": {"arxiv_papers_bronze": {"config": {"max_results_par_categorie": 2}}}}'
docker compose exec dagster uv run dg launch --assets "arxiv_papers_silver,arxiv_quarantaine"
docker compose exec dagster uv run dg launch --assets entrepot_gold
```

## 3. Demonstration des 3 chemins

### 3.1 Chemin nominal (DAG vert)

Materialiser la chaine complete : bronze -> silver + quarantaine -> gold.
Tous les assets sont verts, les 5 checks passent, l'entrepot est charge.

![Chemin nominal](docs/captures/01_nominal.png)

### 3.2 Echec qualite (DAG vert, donnee en quarantaine)

Le pipeline ne casse pas sur une mauvaise donnee : elle est isolee en quarantaine avec son motif,
et le run reste vert. Pour le demontrer, injecter un article corrompu (champs manquants) en bronze :

```bash
docker compose exec dagster uv run python -c "
import boto3, os, json
s3 = boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT_URL'],
    aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
    aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'], region_name='us-east-1')
s3.put_object(Bucket='bronze', Key='arxiv/cs.AI/0000.00000v1.json',
    Body=json.dumps({'id': '0000.00000v1', 'title': 'Article corrompu pour la demo'}).encode())
"
```

Puis materialiser `arxiv_papers_silver` + `arxiv_quarantaine` : le run est vert,
les metadonnees de `arxiv_quarantaine` affichent 1 article (motif `completude`),
et l'objet est visible dans `s3://quarantine/arxiv/motif=completude/rejets.parquet`.

![Echec qualite](docs/captures/02_quarantaine.png)

Nettoyage apres la demo :

```bash
docker compose exec dagster uv run python -c "
import boto3, os
s3 = boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT_URL'],
    aws_access_key_id=os.environ['AWS_ACCESS_KEY_ID'],
    aws_secret_access_key=os.environ['AWS_SECRET_ACCESS_KEY'], region_name='us-east-1')
s3.delete_object(Bucket='bronze', Key='arxiv/cs.AI/0000.00000v1.json')
"
```

### 3.3 Echec technique (DAG rouge)

Une panne d'infrastructure fait echouer le run franchement (pas de donnees partielles) :

```bash
docker compose stop postgres
docker compose exec dagster uv run dg launch --assets entrepot_gold
# -> RUN_FAILURE : psycopg2.OperationalError (hote postgres injoignable)
docker compose start postgres
```

L'asset `entrepot_gold` apparait rouge dans l'UI avec la stack trace de l'erreur.

![Echec technique](docs/captures/03_echec_technique.png)

## 4. Verification de l'idempotence

Principe : chaque couche se reconstruit entierement (silver et quarantaine purgent leurs prefixes
avant reecriture, la gold fait truncate + insert dans une transaction). Rematerialiser un asset
sans nouvelle donnee en amont doit produire un etat strictement identique.

Protocole : executer les requetes ci-dessous, rematerialiser `entrepot_gold`, les re-executer :
les resultats doivent etre identiques.

```sql
-- 1. Volumetrie par table
SELECT 'dim_article' AS table_name, count(*) AS nb FROM dim_article
UNION ALL SELECT 'dim_categorie', count(*) FROM dim_categorie
UNION ALL SELECT 'dim_auteur', count(*) FROM dim_auteur
UNION ALL SELECT 'dim_date', count(*) FROM dim_date
UNION ALL SELECT 'fait_publication', count(*) FROM fait_publication
UNION ALL SELECT 'pont_article_auteur', count(*) FROM pont_article_auteur
ORDER BY table_name;

-- 2. Somme de controle du contenu (insensible a l'ordre d'insertion)
SELECT sum(hashtext(article_id || '|' || version::text || '|' || titre)) AS checksum_articles
FROM dim_article;

SELECT sum(hashtext(article_id || '|' || code_categorie || '|' || est_primaire::text)) AS checksum_faits
FROM fait_publication;

-- 3. Absence de doublons au grain du fait (doit renvoyer 0 ligne)
SELECT article_id, code_categorie, count(*)
FROM fait_publication
GROUP BY article_id, code_categorie
HAVING count(*) > 1;

-- 4. Integrite referentielle : faits orphelins (doit renvoyer 0)
SELECT count(*) AS faits_orphelins
FROM fait_publication f
LEFT JOIN dim_article a ON a.article_id = f.article_id
WHERE a.article_id IS NULL;
```

Cote silver, meme verification sur les fichiers : le nombre de partitions et d'articles est
identique apres deux materialisations successives (visible dans les metadonnees `articles_silver`
et `partitions` des deux runs dans l'UI Dagster).

## Structure du depot

```
tpdag/
  compose.yml          # SeaweedFS, PostgreSQL, Dagster, Metabase
  init.sql             # Schema de l'entrepot (execute au 1er demarrage de Postgres)
  s3.json              # Identites S3 SeaweedFS
  arxiv_pipeline/      # Projet Dagster (uv)
    Dockerfile
    src/arxiv_pipeline/defs/
      assets.py        # bronze, silver + quarantaine, checks qualite, gold
      resources.py     # S3Resource (SeaweedFS) et PostgresResource
  docs/captures/       # Captures d'ecran de la demonstration
```
