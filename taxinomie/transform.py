"""Transformation PySpark : nettoyage, enrichissement et agrégation des trajets d'un mois.

Entrée  : brut/trajets/annee=AAAA/mois=MM/trajets.parquet et brut/zones/taxi_zone_lookup.csv
Sorties : propre/trajets/annee=AAAA/mois=MM (trajets nettoyés et enrichis)
          agregats/<nom>/annee=AAAA/mois=MM   (tables prêtes pour l'entrepôt)

Utilisation :
    python -m taxinomie.transform --mois 2024-01                       # lit et écrit dans S3/MinIO
    python -m taxinomie.transform --mois 2024-01 --racine data/lac     # lac local (sans S3)
"""
from __future__ import annotations

import argparse
import logging
import os
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import Config, charger_config

log = logging.getLogger("taxinomie")

DUREE_MAX_S = 6 * 3600      # au-delà : compteur resté allumé
VITESSE_MAX_MPH = 80        # au-delà : incohérence GPS
NB_EXTREMES = 20

JOURS = {1: "lundi", 2: "mardi", 3: "mercredi", 4: "jeudi", 5: "vendredi", 6: "samedi", 7: "dimanche"}


def session_spark(cfg: Config | None = None, s3: bool = False, nom: str = "taxinomie") -> SparkSession:
    """Session Spark locale ; avec s3=True, ajoute le connecteur s3a (hadoop-aws) et l'adresse MinIO éventuelle."""
    # Exécution locale indépendante du nom d'hôte de la machine (conteneurs, VM)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
    # Les horodatages TLC sont en heure locale de New York sans fuseau : UTC les laisse inchangés.
    builder = (SparkSession.builder.appName(nom).master("local[*]")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.driver.host", "127.0.0.1")
               .config("spark.ui.enabled", "false"))
    if s3:
        builder = (builder
                   .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
                   .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                           "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"))
        if cfg is not None and cfg.s3_endpoint:
            builder = (builder.config("spark.hadoop.fs.s3a.endpoint", cfg.s3_endpoint)
                       .config("spark.hadoop.fs.s3a.path.style.access", "true"))
    return builder.getOrCreate()


@dataclass
class Rapport:
    lues: int
    doublons: int
    zones_manquantes: int
    durees_invalides: int
    distances_invalides: int
    tarifs_negatifs: int
    hors_periode: int
    conservees: int

    @property
    def rejetees(self) -> int:
        return self.lues - self.conservees


def horodatages(df: DataFrame) -> DataFrame:
    """Horodatages sans fuseau (TIMESTAMP_NTZ des fichiers Parquet) convertis en TIMESTAMP, heure inchangée."""
    for champ in df.schema.fields:
        if champ.dataType.typeName() == "timestamp_ntz":
            df = df.withColumn(champ.name, F.col(champ.name).cast("timestamp"))
    return df


def nettoyer(trajets: DataFrame, mois: str) -> tuple[DataFrame, Rapport]:
    """Supprime doublons et lignes incohérentes ; chaque règle est comptée dans le rapport."""
    trajets = horodatages(trajets)
    lues = trajets.count()
    df = trajets.dropDuplicates()
    apres_doublons = df.count()

    debut = F.to_timestamp(F.lit(f"{mois}-01 00:00:00"))
    fin = F.add_months(debut, 1)
    duree = F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")
    regles = {
        "zones_manquantes": F.col("PULocationID").isNull() | F.col("DOLocationID").isNull(),
        "durees_invalides": F.col("pickup_datetime").isNull() | F.col("dropoff_datetime").isNull()
                            | (duree <= 0) | (duree > DUREE_MAX_S),
        "distances_invalides": F.col("trip_miles").isNull() | (F.col("trip_miles") <= 0)
                               | (F.col("trip_miles") / (duree / 3600.0) > VITESSE_MAX_MPH),
        "tarifs_negatifs": F.col("base_passenger_fare") < 0,
        "hors_periode": (F.col("pickup_datetime") < debut) | (F.col("pickup_datetime") >= fin),
    }
    # première règle enfreinte, pour que chaque ligne rejetée ne soit comptée qu'une fois
    motif = F.lit(None).cast("string")
    for nom, condition in reversed(list(regles.items())):
        motif = F.when(F.coalesce(condition, F.lit(False)), F.lit(nom)).otherwise(motif)
    df = df.withColumn("_motif", motif).cache()
    comptes = {r["_motif"]: r["count"] for r in df.groupBy("_motif").count().collect()}
    propre = df.filter(F.col("_motif").isNull()).drop("_motif")
    rapport = Rapport(lues=lues, doublons=lues - apres_doublons,
                      conservees=comptes.get(None, 0), **{k: comptes.get(k, 0) for k in regles})
    log.info("nettoyage %s : %s", mois, rapport)
    return propre, rapport


def enrichir(trajets: DataFrame, zones: DataFrame) -> DataFrame:
    """Ajoute durées, vitesse, attente, calendrier, prix total et noms des zones."""
    z = zones.select(F.col("LocationID").cast("int").alias("id"), F.col("Borough").alias("arrondissement"),
                     F.col("Zone").alias("zone"), F.col("service_zone").alias("type_zone"))
    depart = z.select(*[F.col(c).alias(f"{c}_depart" if c != "id" else "PULocationID") for c in z.columns])
    arrivee = z.select(*[F.col(c).alias(f"{c}_arrivee" if c != "id" else "DOLocationID") for c in z.columns])
    duree_s = F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")
    prix_total = sum(F.coalesce(F.col(c), F.lit(0.0)) for c in
                     ["base_passenger_fare", "tolls", "bcf", "sales_tax", "congestion_surcharge", "airport_fee", "tips"])
    jour_iso = ((F.dayofweek("pickup_datetime") + 5) % 7) + 1   # Spark : 1 = dimanche ; ici 1 = lundi
    return (trajets
            .withColumn("duree_min", F.round(duree_s / 60.0, 2))
            .withColumn("vitesse_mph", F.round(F.col("trip_miles") / (duree_s / 3600.0), 2))
            .withColumn("attente_min", F.round(
                (F.col("pickup_datetime").cast("long") - F.col("request_datetime").cast("long")) / 60.0, 2))
            .withColumn("date_trajet", F.to_date("pickup_datetime"))
            .withColumn("heure", F.hour("pickup_datetime"))
            .withColumn("jour_semaine", jour_iso)
            .withColumn("week_end", jour_iso >= 6)
            .withColumn("prix_total", F.round(prix_total, 2))
            .withColumn("pct_pourboire", F.round(F.when(F.col("base_passenger_fare") > 0,
                                                       100 * F.col("tips") / F.col("base_passenger_fare")), 2))
            .withColumn("partage_demande", F.col("shared_request_flag") == "Y")
            .join(F.broadcast(depart), "PULocationID", "left")
            .join(F.broadcast(arrivee), "DOLocationID", "left")
            .withColumn("aeroport", F.coalesce((F.col("type_zone_depart").isin("Airports", "EWR"))
                                               | (F.col("type_zone_arrivee").isin("Airports", "EWR")), F.lit(False))))


def _indicateurs():
    return [
        F.count("*").alias("trajets"),
        F.round(F.avg("duree_min"), 2).alias("duree_moyenne_min"),
        F.round(F.avg("trip_miles"), 2).alias("distance_moyenne_miles"),
        F.round(F.avg("attente_min"), 2).alias("attente_moyenne_min"),
        F.round(F.avg("prix_total"), 2).alias("prix_moyen"),
    ]


def agreger(trajets: DataFrame) -> dict[str, DataFrame]:
    """Tables du tableau de bord : pics horaires, zones, trajets fréquents, saisonnalité, extrêmes."""
    jours = F.create_map(*[x for k, v in JOURS.items() for x in (F.lit(k), F.lit(v))])
    par_heure = (trajets.groupBy("jour_semaine", "heure").agg(*_indicateurs(),
                                                                F.round(F.avg("vitesse_mph"), 2).alias("vitesse_moyenne_mph"))
                 .withColumn("nom_jour", jours[F.col("jour_semaine")]))
    zones_depart = (trajets.groupBy(F.col("PULocationID").alias("location_id"),
                                    F.col("arrondissement_depart").alias("arrondissement"),
                                    F.col("zone_depart").alias("zone"))
                    .agg(*_indicateurs()).withColumn("sens", F.lit("depart")))
    zones_arrivee = (trajets.groupBy(F.col("DOLocationID").alias("location_id"),
                                     F.col("arrondissement_arrivee").alias("arrondissement"),
                                     F.col("zone_arrivee").alias("zone"))
                     .agg(*_indicateurs()).withColumn("sens", F.lit("arrivee")))
    paires = (trajets.groupBy("zone_depart", "zone_arrivee").agg(*_indicateurs())
              .withColumn("rang", F.row_number().over(Window.orderBy(F.desc("trajets"), "zone_depart", "zone_arrivee")))
              .filter(F.col("rang") <= 100))
    par_jour = (trajets.groupBy("date_trajet", "jour_semaine", "week_end")
                .agg(*_indicateurs(), F.round(F.sum("prix_total"), 2).alias("chiffre_affaires"),
                     F.round(F.avg("pct_pourboire"), 2).alias("pourboire_moyen_pct"))
                .withColumn("nom_jour", jours[F.col("jour_semaine")]))
    colonnes = ["pickup_datetime", "zone_depart", "zone_arrivee", "trip_miles", "duree_min", "prix_total"]
    courts = (trajets.withColumn("rang", F.row_number().over(Window.orderBy("trip_miles", "duree_min", "pickup_datetime")))
              .filter(F.col("rang") <= NB_EXTREMES).select(F.lit("plus court").alias("categorie"), "rang", *colonnes))
    longs = (trajets.withColumn("rang", F.row_number().over(Window.orderBy(F.desc("trip_miles"), F.desc("duree_min"), "pickup_datetime")))
             .filter(F.col("rang") <= NB_EXTREMES).select(F.lit("plus long").alias("categorie"), "rang", *colonnes))
    return {
        "activite_horaire": par_heure,
        "zones": zones_depart.unionByName(zones_arrivee),
        "trajets_frequents": paires,
        "activite_quotidienne": par_jour,
        "trajets_extremes": courts.unionByName(longs),
    }


def chemins(racine: str, mois: str) -> dict[str, str]:
    annee, m = mois.split("-")
    partition = f"annee={annee}/mois={m}"
    racine = racine.rstrip("/")
    return {
        "trajets": f"{racine}/brut/trajets/{partition}/trajets.parquet",
        "zones": f"{racine}/brut/zones/taxi_zone_lookup.csv",
        "propre": f"{racine}/propre/trajets/{partition}",
        "agregats": f"{racine}/agregats/{{nom}}/{partition}",
    }


def transformer_mois(spark: SparkSession, racine: str, mois: str) -> Rapport:
    """Lit un mois brut, écrit les trajets propres et les agrégats (écrasement de la partition : idempotent)."""
    c = chemins(racine, mois)
    trajets = spark.read.parquet(c["trajets"])
    zones = spark.read.csv(c["zones"], header=True)
    propre, rapport = nettoyer(trajets, mois)
    enrichi = enrichir(propre, zones).cache()
    enrichi.write.mode("overwrite").parquet(c["propre"])
    for nom, table in agreger(enrichi).items():
        table.coalesce(1).write.mode("overwrite").parquet(c["agregats"].format(nom=nom))
    enrichi.unpersist()
    log.info("%s : %d trajets propres, %d rejetés", mois, rapport.conservees, rapport.rejetees)
    return rapport


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Transformation PySpark des trajets")
    parser.add_argument("--mois", action="append", help="mois AAAA-MM (remplace la configuration)")
    parser.add_argument("--racine", help="racine du lac (défaut : s3a://<bucket>)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    cfg = charger_config()
    racine = args.racine or f"s3a://{cfg.s3_bucket}"
    spark = session_spark(cfg, s3=racine.startswith("s3a://"))
    try:
        for mois in args.mois or cfg.mois:
            transformer_mois(spark, racine, mois)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
