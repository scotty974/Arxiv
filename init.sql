-- Schema de l'entrepot gold (execute au premier demarrage du conteneur postgres)

-- Base applicative pour Metabase (service metabase du compose)
CREATE DATABASE metabaseappdb;

CREATE TABLE IF NOT EXISTS dim_article (
    article_id   TEXT PRIMARY KEY,
    version      INTEGER NOT NULL,
    titre        TEXT NOT NULL,
    resume       TEXT NOT NULL,
    pdf_url      TEXT,
    published_ts TIMESTAMPTZ NOT NULL,
    updated_ts   TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_categorie (
    code    TEXT PRIMARY KEY,
    archive TEXT NOT NULL,
    libelle TEXT
);

CREATE TABLE IF NOT EXISTS dim_auteur (
    auteur_id INTEGER PRIMARY KEY,
    nom       TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_date (
    date    DATE PRIMARY KEY,
    semaine INTEGER NOT NULL,
    mois    INTEGER NOT NULL,
    annee   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS fait_publication (
    article_id       TEXT NOT NULL REFERENCES dim_article(article_id),
    code_categorie   TEXT NOT NULL REFERENCES dim_categorie(code),
    date_publication DATE NOT NULL REFERENCES dim_date(date),
    est_primaire     BOOLEAN NOT NULL,
    PRIMARY KEY (article_id, code_categorie)
);

CREATE TABLE IF NOT EXISTS pont_article_auteur (
    article_id TEXT NOT NULL REFERENCES dim_article(article_id),
    auteur_id  INTEGER NOT NULL REFERENCES dim_auteur(auteur_id),
    rang       INTEGER NOT NULL,
    PRIMARY KEY (article_id, auteur_id)
);

CREATE TABLE IF NOT EXISTS fait_relation_article (
    article_source TEXT NOT NULL REFERENCES dim_article(article_id),
    article_cible  TEXT NOT NULL REFERENCES dim_article(article_id),
    type_relation  TEXT NOT NULL,
    score          REAL,
    methode        TEXT,
    calcule_le     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (article_source, article_cible, type_relation)
);
