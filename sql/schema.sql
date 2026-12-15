-- Entrepôt taxinomie : compatible Amazon Redshift et PostgreSQL (utilisé en local).
-- Les attributs entre /*REDSHIFT ... */ (distribution, tri) ne sont activés que sur Redshift.
-- Une colonne `mois` (AAAA-MM) sur chaque table de faits permet de recharger un mois sans doublons.

CREATE TABLE IF NOT EXISTS dim_zone (
    location_id     INTEGER NOT NULL PRIMARY KEY,
    arrondissement  VARCHAR(50),
    zone            VARCHAR(100),
    type_zone       VARCHAR(50)
) /*REDSHIFT DISTSTYLE ALL*/;

CREATE TABLE IF NOT EXISTS fait_trajets (
    mois                    CHAR(7) NOT NULL,
    demande_le              TIMESTAMP,
    prise_en_charge_le      TIMESTAMP NOT NULL,
    depose_le               TIMESTAMP NOT NULL,
    date_trajet             DATE NOT NULL,
    heure                   INTEGER NOT NULL,
    jour_semaine            INTEGER NOT NULL,
    week_end                BOOLEAN NOT NULL,
    zone_depart_id          INTEGER NOT NULL,
    zone_arrivee_id         INTEGER NOT NULL,
    distance_miles          DOUBLE PRECISION NOT NULL,
    duree_min               DOUBLE PRECISION NOT NULL,
    vitesse_mph             DOUBLE PRECISION,
    attente_min             DOUBLE PRECISION,
    prix_base               DOUBLE PRECISION,
    pourboire               DOUBLE PRECISION,
    pct_pourboire           DOUBLE PRECISION,
    prix_total              DOUBLE PRECISION,
    remuneration_chauffeur  DOUBLE PRECISION,
    partage_demande         BOOLEAN,
    aeroport                BOOLEAN NOT NULL
) /*REDSHIFT DISTSTYLE EVEN SORTKEY (prise_en_charge_le)*/;

CREATE TABLE IF NOT EXISTS agg_activite_horaire (
    mois                    CHAR(7) NOT NULL,
    jour_semaine            INTEGER NOT NULL,
    nom_jour                VARCHAR(10) NOT NULL,
    heure                   INTEGER NOT NULL,
    trajets                 BIGINT NOT NULL,
    duree_moyenne_min       DOUBLE PRECISION,
    distance_moyenne_miles  DOUBLE PRECISION,
    attente_moyenne_min     DOUBLE PRECISION,
    prix_moyen              DOUBLE PRECISION,
    vitesse_moyenne_mph     DOUBLE PRECISION,
    PRIMARY KEY (mois, jour_semaine, heure)
);

CREATE TABLE IF NOT EXISTS agg_zones (
    mois                    CHAR(7) NOT NULL,
    sens                    VARCHAR(10) NOT NULL,
    location_id             INTEGER NOT NULL,
    arrondissement          VARCHAR(50),
    zone                    VARCHAR(100),
    trajets                 BIGINT NOT NULL,
    duree_moyenne_min       DOUBLE PRECISION,
    distance_moyenne_miles  DOUBLE PRECISION,
    attente_moyenne_min     DOUBLE PRECISION,
    prix_moyen              DOUBLE PRECISION,
    PRIMARY KEY (mois, sens, location_id)
);

CREATE TABLE IF NOT EXISTS agg_trajets_frequents (
    mois                    CHAR(7) NOT NULL,
    rang                    INTEGER NOT NULL,
    zone_depart             VARCHAR(100),
    zone_arrivee            VARCHAR(100),
    trajets                 BIGINT NOT NULL,
    duree_moyenne_min       DOUBLE PRECISION,
    distance_moyenne_miles  DOUBLE PRECISION,
    attente_moyenne_min     DOUBLE PRECISION,
    prix_moyen              DOUBLE PRECISION,
    PRIMARY KEY (mois, rang)
);

CREATE TABLE IF NOT EXISTS agg_activite_quotidienne (
    mois                    CHAR(7) NOT NULL,
    date_trajet             DATE NOT NULL PRIMARY KEY,
    jour_semaine            INTEGER NOT NULL,
    nom_jour                VARCHAR(10) NOT NULL,
    week_end                BOOLEAN NOT NULL,
    trajets                 BIGINT NOT NULL,
    duree_moyenne_min       DOUBLE PRECISION,
    distance_moyenne_miles  DOUBLE PRECISION,
    attente_moyenne_min     DOUBLE PRECISION,
    prix_moyen              DOUBLE PRECISION,
    chiffre_affaires        DOUBLE PRECISION,
    pourboire_moyen_pct     DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS agg_trajets_extremes (
    mois                    CHAR(7) NOT NULL,
    categorie               VARCHAR(20) NOT NULL,
    rang                    INTEGER NOT NULL,
    prise_en_charge_le      TIMESTAMP NOT NULL,
    zone_depart             VARCHAR(100),
    zone_arrivee            VARCHAR(100),
    distance_miles          DOUBLE PRECISION NOT NULL,
    duree_min               DOUBLE PRECISION NOT NULL,
    prix_total              DOUBLE PRECISION,
    PRIMARY KEY (mois, categorie, rang)
);

-- Journal : une ligne par table et par chargement réussi
CREATE TABLE IF NOT EXISTS journal_chargements (
    mois         CHAR(7) NOT NULL,
    nom_table    VARCHAR(50) NOT NULL,
    lignes       BIGINT NOT NULL,
    charge_le    TIMESTAMP NOT NULL
);

-- Vues lues par Power BI -------------------------------------------------------------------------

CREATE OR REPLACE VIEW v_synthese_mensuelle AS
SELECT mois,
       COUNT(*)                                        AS trajets,
       AVG(duree_min)                                  AS duree_moyenne_min,
       AVG(distance_miles)                             AS distance_moyenne_miles,
       AVG(attente_min)                                AS attente_moyenne_min,
       AVG(prix_total)                                 AS prix_moyen,
       SUM(prix_total)                                 AS chiffre_affaires,
       AVG(CASE WHEN pourboire > 0 THEN 1.0 ELSE 0 END) AS part_avec_pourboire,
       AVG(CASE WHEN aeroport THEN 1.0 ELSE 0 END)      AS part_aeroport,
       AVG(CASE WHEN week_end THEN 1.0 ELSE 0 END)      AS part_week_end
FROM fait_trajets
GROUP BY mois;

-- Créneaux (jour x heure) classés du plus au moins chargé, avec leur poids par rapport à la moyenne
CREATE OR REPLACE VIEW v_pics_horaires AS
SELECT mois, jour_semaine, nom_jour, heure, trajets, duree_moyenne_min, attente_moyenne_min,
       trajets / AVG(trajets * 1.0) OVER (PARTITION BY mois)           AS indice_affluence,
       RANK() OVER (PARTITION BY mois ORDER BY trajets DESC)           AS rang
FROM agg_activite_horaire;

-- Bilan par zone : départs, arrivées et solde (zones qui se vident ou se remplissent de voitures)
CREATE OR REPLACE VIEW v_zones_bilan AS
SELECT mois, location_id, MAX(arrondissement) AS arrondissement, MAX(zone) AS zone,
       SUM(CASE WHEN sens = 'depart' THEN trajets ELSE 0 END)                      AS departs,
       SUM(CASE WHEN sens = 'arrivee' THEN trajets ELSE 0 END)                     AS arrivees,
       SUM(CASE WHEN sens = 'arrivee' THEN trajets ELSE -trajets END)              AS solde,
       SUM(trajets)                                                                 AS passages
FROM agg_zones
GROUP BY mois, location_id;
