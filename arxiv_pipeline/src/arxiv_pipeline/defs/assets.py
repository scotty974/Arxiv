import io
import json
import re
from datetime import datetime, timedelta, timezone

import arxiv
import dagster as dg
import pandas as pd
import requests
from dagster_aws.s3 import S3Resource
from psycopg2.extras import execute_values

from arxiv_pipeline.defs.resources import PostgresResource

# Code arxiv -> libelle (sert aussi a alimenter dim_categorie dans la gold)
ARXIV_CATEGORIES = {
    # Informatique
    "cs.AI": "Intelligence artificielle",
    "cs.CL": "Calcul et langage (NLP)",
    "cs.CV": "Vision par ordinateur",
    "cs.LG": "Machine learning",
    "cs.NE": "Calcul neuronal et evolutif",
    "cs.IR": "Recherche d'information",
    "cs.DB": "Bases de donnees",
    "cs.DS": "Structures de donnees et algorithmes",
    "cs.DC": "Calcul distribue et parallele",
    "cs.SE": "Genie logiciel",
    "cs.CR": "Cryptographie et securite",
    "cs.NI": "Reseaux et architecture internet",
    "cs.RO": "Robotique",
    "cs.HC": "Interaction homme-machine",
    "cs.SI": "Reseaux sociaux et d'information",
    "cs.GT": "Theorie des jeux",
    "cs.CY": "Informatique et societe",
    "cs.PL": "Langages de programmation",
    "cs.OS": "Systemes d'exploitation",
    "cs.IT": "Theorie de l'information",
    # Statistiques
    "stat.ML": "Machine learning",
    "stat.ME": "Methodologie",
    "stat.AP": "Applications",
    "stat.TH": "Theorie statistique",
    "stat.CO": "Calcul statistique",
    # Mathematiques
    "math.OC": "Optimisation et controle",
    "math.PR": "Probabilites",
    "math.ST": "Statistiques",
    "math.NA": "Analyse numerique",
    "math.CO": "Combinatoire",
    "math.LO": "Logique",
    # Autres domaines
    "quant-ph": "Physique quantique",
    "physics.data-an": "Analyse de donnees en physique",
    "q-bio.NC": "Neurosciences",
    "q-fin.ST": "Finance quantitative - statistiques",
    "econ.EM": "Econometrie",
    "eess.AS": "Audio et parole",
    "eess.IV": "Image et video",
    "eess.SP": "Traitement du signal",
    "eess.SY": "Systemes et controle",
}

BRONZE_BUCKET = "bronze"


class ArxivIngestionConfig(dg.Config):
    max_results_par_categorie: int = 100


@dg.asset(group_name="ingestion", kinds={"s3"})
def arxiv_papers_bronze(
    context: dg.AssetExecutionContext,
    config: ArxivIngestionConfig,
    s3: S3Resource,
) -> dg.MaterializeResult:
    """Telecharge les articles Arxiv (PDF + metadonnees) dans la couche bronze sur SeaweedFS."""

    client = arxiv.Client()
    s3_client = s3.get_client()

    buckets = {b["Name"] for b in s3_client.list_buckets()["Buckets"]}
    if BRONZE_BUCKET not in buckets:
        s3_client.create_bucket(Bucket=BRONZE_BUCKET)

    total = 0
    par_categorie = {}
    for category in ARXIV_CATEGORIES:
        search = arxiv.Search(
            query=f"cat:{category}",
            max_results=config.max_results_par_categorie,
            sort_by=arxiv.SortCriterion.SubmittedDate
        )

        count = 0
        for paper in client.results(search):
            paper_id = paper.get_short_id()
            prefix = f"arxiv/{category}/{paper_id}"

            metadata = {
                "id": paper_id,
                "entry_id": paper.entry_id,
                "title": paper.title,
                "summary": paper.summary,
                "authors": [a.name for a in paper.authors],
                "published": paper.published.isoformat(),
                "updated": paper.updated.isoformat(),
                "primary_category": paper.primary_category,
                "categories": paper.categories,
                "pdf_url": paper.pdf_url,
            }
            s3_client.put_object(
                Bucket=BRONZE_BUCKET,
                Key=f"{prefix}.json",
                Body=json.dumps(metadata, ensure_ascii=False).encode("utf-8"),
                ContentType="application/json",
            )

            if paper.pdf_url:
                pdf = requests.get(paper.pdf_url, timeout=60)
                pdf.raise_for_status()
                s3_client.put_object(
                    Bucket=BRONZE_BUCKET,
                    Key=f"{prefix}.pdf",
                    Body=pdf.content,
                    ContentType="application/pdf",
                )

            count += 1

        context.log.info(f"{category}: {count} articles stockes dans s3://{BRONZE_BUCKET}/arxiv/{category}/")
        par_categorie[category] = count
        total += count

    return dg.MaterializeResult(
        metadata={
            "total_articles": total,
            "bucket": BRONZE_BUCKET,
            "par_categorie": dg.MetadataValue.json(par_categorie),
        }
    )


SILVER_BUCKET = "silver"
QUARANTINE_BUCKET = "quarantine"
SILVER_PREFIX = "arxiv/"
CHAMPS_REQUIS = ["id", "title", "summary", "authors", "published", "updated", "primary_category", "categories"]
# Ids nouveau style (2607.05394v1) et ancien style (math/0309136v1)
ARXIV_ID_RE = re.compile(r"^(\d{4}\.\d{4,5}|[a-z-]+(\.[A-Z]{2})?/\d{7})v\d+$")


class SilverConfig(dg.Config):
    fraicheur_max_jours: int = 365


def _preparer_bucket(s3_client, bucket: str):
    """Cree le bucket si besoin et purge les anciennes donnees (idempotence)."""
    buckets = {b["Name"] for b in s3_client.list_buckets()["Buckets"]}
    if bucket not in buckets:
        s3_client.create_bucket(Bucket=bucket)
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=SILVER_PREFIX):
        cles = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if cles:
            s3_client.delete_objects(Bucket=bucket, Delete={"Objects": cles})


def _charger_bronze(s3_client) -> list[dict]:
    articles = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BRONZE_BUCKET, Prefix="arxiv/"):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".json"):
                body = s3_client.get_object(Bucket=BRONZE_BUCKET, Key=obj["Key"])["Body"].read()
                articles.append(json.loads(body))
    return articles


@dg.multi_asset(
    specs=[
        dg.AssetSpec("arxiv_papers_silver", deps=[arxiv_papers_bronze], group_name="transformation", kinds={"s3"}),
        dg.AssetSpec("arxiv_quarantaine", deps=[arxiv_papers_bronze], group_name="transformation", kinds={"s3"}),
    ]
)
def transformation_silver(
    context: dg.AssetExecutionContext,
    config: SilverConfig,
    s3: S3Resource,
):
    """Nettoie la couche bronze selon les 5 regles de qualite (completude,
    exactitude, coherence, fraicheur, unicite). Les articles valides partent
    en silver, les rejets en quarantaine avec leur motif."""

    s3_client = s3.get_client()
    bruts = _charger_bronze(s3_client)

    limite_fraicheur = datetime.now(timezone.utc) - timedelta(days=config.fraicheur_max_jours)
    horodatage = datetime.now(timezone.utc).isoformat()
    valides = []
    quarantaine = []

    def rejeter(article: dict, motif: str):
        quarantaine.append({**article, "motif_rejet": motif, "rejete_le": horodatage})

    for article in bruts:
        # 1. Completude : tous les champs requis presents et non vides
        if any(not article.get(champ) for champ in CHAMPS_REQUIS):
            rejeter(article, "completude")
            continue

        # 2. Exactitude : format d'id Arxiv valide et dates parsables
        try:
            publie = datetime.fromisoformat(article["published"])
            maj = datetime.fromisoformat(article["updated"])
        except ValueError:
            rejeter(article, "exactitude")
            continue
        if not ARXIV_ID_RE.match(article["id"]):
            rejeter(article, "exactitude")
            continue

        # 3. Coherence : dates dans le bon ordre, texte normalise,
        #    categorie primaire presente dans la liste des categories
        if publie > maj:
            rejeter(article, "coherence")
            continue
        article["title"] = " ".join(article["title"].split())
        article["summary"] = " ".join(article["summary"].split())
        if article["primary_category"] not in article["categories"]:
            article["categories"] = [article["primary_category"]] + article["categories"]

        # 4. Fraicheur : article publie dans la fenetre autorisee
        if publie < limite_fraicheur:
            rejeter(article, "fraicheur")
            continue

        valides.append(article)

    # 5. Unicite : un article multi-categories est duplique dans bronze,
    #    on garde une seule entree par id (la version la plus recente)
    par_id: dict[str, dict] = {}
    for article in valides:
        base_id, version = article["id"].rsplit("v", 1)
        deja = par_id.get(base_id)
        if deja is None or int(version) > int(deja["id"].rsplit("v", 1)[1]):
            par_id[base_id] = article
    doublons = len(valides) - len(par_id)
    finaux = sorted(par_id.values(), key=lambda a: a["published"], reverse=True)

    _preparer_bucket(s3_client, SILVER_BUCKET)
    _preparer_bucket(s3_client, QUARANTINE_BUCKET)

    # Ecriture silver : parquet partitionne par date de publication (style Hive)
    df = pd.DataFrame(finaux)
    df["published_date"] = df["published"].str[:10]
    partitions = 0
    for date, groupe in df.groupby("published_date"):
        tampon = io.BytesIO()
        groupe.drop(columns=["published_date"]).to_parquet(tampon, index=False)
        s3_client.put_object(
            Bucket=SILVER_BUCKET,
            Key=f"{SILVER_PREFIX}published_date={date}/articles.parquet",
            Body=tampon.getvalue(),
        )
        partitions += 1

    # Ecriture quarantaine : parquet partitionne par motif de rejet
    par_motif = {}
    if quarantaine:
        df_quarantaine = pd.DataFrame(quarantaine)
        for motif, groupe in df_quarantaine.groupby("motif_rejet"):
            tampon = io.BytesIO()
            groupe.to_parquet(tampon, index=False)
            s3_client.put_object(
                Bucket=QUARANTINE_BUCKET,
                Key=f"{SILVER_PREFIX}motif={motif}/rejets.parquet",
                Body=tampon.getvalue(),
            )
            par_motif[motif] = len(groupe)

    yield dg.MaterializeResult(
        asset_key="arxiv_papers_silver",
        metadata={
            "entrees_bronze": len(bruts),
            "articles_silver": len(finaux),
            "doublons_supprimes": doublons,
            "partitions": partitions,
            "sortie": f"s3://{SILVER_BUCKET}/{SILVER_PREFIX}published_date=YYYY-MM-DD/articles.parquet",
        },
    )
    yield dg.MaterializeResult(
        asset_key="arxiv_quarantaine",
        metadata={
            "articles_en_quarantaine": len(quarantaine),
            "par_motif": dg.MetadataValue.json(par_motif),
            "sortie": f"s3://{QUARANTINE_BUCKET}/{SILVER_PREFIX}motif=<regle>/rejets.parquet",
        },
    )


def _charger_silver(s3_client) -> list[dict]:
    articles = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=SILVER_BUCKET, Prefix=SILVER_PREFIX):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                corps = s3_client.get_object(Bucket=SILVER_BUCKET, Key=obj["Key"])["Body"].read()
                df = pd.read_parquet(io.BytesIO(corps))
                articles.extend(df.to_dict("records"))
    return articles


def _champ_vide(valeur) -> bool:
    if valeur is None:
        return True
    if hasattr(valeur, "__len__"):
        return len(valeur) == 0
    return False


@dg.multi_asset_check(
    specs=[
        dg.AssetCheckSpec(name="completude", asset="arxiv_papers_silver"),
        dg.AssetCheckSpec(name="exactitude", asset="arxiv_papers_silver"),
        dg.AssetCheckSpec(name="coherence", asset="arxiv_papers_silver"),
        dg.AssetCheckSpec(name="fraicheur", asset="arxiv_papers_silver"),
        dg.AssetCheckSpec(name="unicite", asset="arxiv_papers_silver"),
    ]
)
def controles_qualite_silver(context, s3: S3Resource):
    articles = _charger_silver(s3.get_client())

    incomplets = sum(
        1 for a in articles if any(_champ_vide(a.get(champ)) for champ in CHAMPS_REQUIS)
    )
    yield dg.AssetCheckResult(
        check_name="completude",
        passed=incomplets == 0,
        metadata={"articles_incomplets": incomplets},
    )

    inexacts = sum(1 for a in articles if not ARXIV_ID_RE.match(a.get("id", "")))
    yield dg.AssetCheckResult(
        check_name="exactitude",
        passed=inexacts == 0,
        metadata={"ids_invalides": inexacts},
    )

    incoherents = sum(
        1 for a in articles
        if a["primary_category"] not in a["categories"] or a["published"] > a["updated"]
    )
    yield dg.AssetCheckResult(
        check_name="coherence",
        passed=incoherents == 0,
        metadata={"articles_incoherents": incoherents},
    )

    limite = datetime.now(timezone.utc) - timedelta(days=365)
    obsoletes = sum(
        1 for a in articles if datetime.fromisoformat(a["published"]) < limite
    )
    yield dg.AssetCheckResult(
        check_name="fraicheur",
        passed=obsoletes == 0,
        metadata={"articles_obsoletes": obsoletes},
    )

    ids = [a["id"].rsplit("v", 1)[0] for a in articles]
    doublons = len(ids) - len(set(ids))
    yield dg.AssetCheckResult(
        check_name="unicite",
        passed=doublons == 0,
        metadata={"doublons": doublons},
    )


@dg.asset(group_name="gold", kinds={"postgres"}, deps=["arxiv_papers_silver"])
def entrepot_gold(
    context: dg.AssetExecutionContext,
    s3: S3Resource,
    postgres: PostgresResource,
) -> dg.MaterializeResult:
    """Charge l'entrepot Postgres (schema en etoile) depuis la couche silver.
    Le schema est cree par init.sql au premier demarrage du conteneur postgres."""

    articles = _charger_silver(s3.get_client())

    lignes_article = []
    dates = {}
    categories = {}
    auteurs = {}
    faits = []
    pont = []

    for a in articles:
        base_id, version = a["id"].rsplit("v", 1)
        publie = datetime.fromisoformat(a["published"])
        date_pub = publie.date()

        lignes_article.append(
            (base_id, int(version), a["title"], a["summary"], a["pdf_url"], a["published"], a["updated"])
        )
        dates[date_pub] = (date_pub, publie.isocalendar()[1], publie.month, publie.year)

        for code in dict.fromkeys(a["categories"]):
            archive = code.split(".")[0] if "." in code else code
            categories[code] = (code, archive, ARXIV_CATEGORIES.get(code))
            faits.append((base_id, code, date_pub, code == a["primary_category"]))

        rang = 0
        for nom in dict.fromkeys(a["authors"]):
            if nom not in auteurs:
                auteurs[nom] = len(auteurs) + 1
            rang += 1
            pont.append((base_id, auteurs[nom], rang))

    conn = postgres.get_connection()
    try:
        with conn.cursor() as cur:
            # Rechargement complet : les relations seront recalculees en aval
            cur.execute(
                "TRUNCATE fait_publication, pont_article_auteur, fait_relation_article, "
                "dim_article, dim_auteur, dim_categorie, dim_date"
            )
            execute_values(cur, "INSERT INTO dim_article VALUES %s", lignes_article)
            execute_values(cur, "INSERT INTO dim_categorie VALUES %s", list(categories.values()))
            execute_values(cur, "INSERT INTO dim_auteur (auteur_id, nom) VALUES %s",
                           [(i, nom) for nom, i in auteurs.items()])
            execute_values(cur, "INSERT INTO dim_date VALUES %s", list(dates.values()))
            execute_values(cur, "INSERT INTO fait_publication VALUES %s", faits)
            execute_values(cur, "INSERT INTO pont_article_auteur VALUES %s", pont)
        conn.commit()
    finally:
        conn.close()

    return dg.MaterializeResult(
        metadata={
            "dim_article": len(lignes_article),
            "dim_categorie": len(categories),
            "dim_auteur": len(auteurs),
            "dim_date": len(dates),
            "fait_publication": len(faits),
            "pont_article_auteur": len(pont),
        }
    )
