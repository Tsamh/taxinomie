"""Transformation PySpark sur le jeu de démonstration (Spark local)."""
import shutil
from datetime import datetime, timedelta

import pytest

pytest.importorskip("pyspark")

from taxinomie.demo import generer  # noqa: E402
from taxinomie.transform import agreger, chemins, enrichir, nettoyer, session_spark, transformer_mois  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = session_spark()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def _trajet(jour=10, **kw):
    """Trajet valide (JFK -> Times Square, 20 min) ; `jour` décale toutes les dates du trajet."""
    d = timedelta(days=jour - 10)
    base = dict(hvfhs_license_num="HV0003", request_datetime=datetime(2024, 1, 10, 8, 0),
                on_scene_datetime=datetime(2024, 1, 10, 8, 3), pickup_datetime=datetime(2024, 1, 10, 8, 5),
                dropoff_datetime=datetime(2024, 1, 10, 8, 25), PULocationID=132, DOLocationID=230,
                trip_miles=15.0, trip_time=1200, base_passenger_fare=40.0, tolls=0.0, bcf=1.0, sales_tax=3.55,
                congestion_surcharge=2.75, airport_fee=2.5, tips=8.0, driver_pay=30.0,
                shared_request_flag="N", shared_match_flag="N", wav_request_flag="N")
    for c in ("request_datetime", "on_scene_datetime", "pickup_datetime", "dropoff_datetime"):
        base[c] += d
    base.update(kw)
    return base


def _df(spark, lignes):
    schema = ("hvfhs_license_num string, request_datetime timestamp, on_scene_datetime timestamp, "
              "pickup_datetime timestamp, dropoff_datetime timestamp, PULocationID int, DOLocationID int, "
              "trip_miles double, trip_time long, base_passenger_fare double, tolls double, bcf double, "
              "sales_tax double, congestion_surcharge double, airport_fee double, tips double, driver_pay double, "
              "shared_request_flag string, shared_match_flag string, wav_request_flag string")
    noms = [c.split()[0] for c in schema.split(", ")]
    return spark.createDataFrame([tuple(l[n] for n in noms) for l in lignes], schema)


@pytest.fixture
def zones(spark, tmp_path):
    chemin = generer(tmp_path, nb=10)["zones"]
    return spark.read.csv(str(chemin), header=True)


def test_regles_de_nettoyage(spark):
    lignes = [
        _trajet(),
        _trajet(),                                                    # doublon exact
        _trajet(11, PULocationID=None),
        _trajet(dropoff_datetime=datetime(2024, 1, 10, 8, 0)),        # arrivée avant départ
        _trajet(12, trip_miles=0.0),
        _trajet(13, trip_miles=60.0),                                  # 180 mph
        _trajet(14, base_passenger_fare=-5.0),
        _trajet(32),                                                   # 1er février : hors période
    ]
    df = _df(spark, lignes)
    propre, r = nettoyer(df, "2024-01")
    assert (r.lues, r.doublons, r.conservees) == (8, 1, 1)
    assert (r.zones_manquantes, r.durees_invalides, r.distances_invalides, r.tarifs_negatifs, r.hors_periode) == (1, 1, 2, 1, 1)
    assert r.rejetees == 7 and propre.count() == 1


def test_enrichissement(spark, zones):
    df = _df(spark, [_trajet()])
    t = enrichir(df, zones).collect()[0]
    assert t.duree_min == 20.0 and t.vitesse_mph == 45.0 and t.attente_min == 5.0
    assert t.heure == 8 and t.jour_semaine == 3 and not t.week_end   # 10/01/2024 = mercredi
    assert t.prix_total == 57.8 and t.pct_pourboire == 20.0
    assert t.zone_depart == "JFK Airport" and t.zone_arrivee == "Times Sq/Theatre District" and t.aeroport


def test_agregats(spark, zones):
    lignes = [_trajet(), _trajet(pickup_datetime=datetime(2024, 1, 13, 23, 0), dropoff_datetime=datetime(2024, 1, 13, 23, 10),
                                 PULocationID=79, DOLocationID=255, trip_miles=2.0)]
    tables = agreger(enrichir(_df(spark, lignes), zones))
    assert set(tables) == {"activite_horaire", "zones", "trajets_frequents", "activite_quotidienne", "trajets_extremes"}
    horaire = {(r.nom_jour, r.heure): r.trajets for r in tables["activite_horaire"].collect()}
    assert horaire == {("mercredi", 8): 1, ("samedi", 23): 1}
    assert tables["zones"].filter("sens = 'depart'").count() == 2
    extremes = tables["trajets_extremes"].orderBy("categorie", "rang").collect()
    assert extremes[0].categorie == "plus court" and extremes[0].trip_miles == 2.0
    assert [r.trip_miles for r in extremes if r.categorie == "plus long"][0] == 15.0


def test_mois_complet_sur_le_lac_local(spark, tmp_path):
    demo = generer(tmp_path / "demo", mois="2024-03", nb=4000)
    c = chemins(str(tmp_path / "lac"), "2024-03")
    for cle in ("trajets", "zones"):
        dest = tmp_path / c[cle].split(str(tmp_path) + "/")[1]
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(demo[cle], dest)
    rapport = transformer_mois(spark, str(tmp_path / "lac"), "2024-03")
    assert rapport.rejetees > 0 and rapport.conservees > 3500
    propre = spark.read.parquet(c["propre"])
    assert propre.count() == rapport.conservees
    total = spark.read.parquet(c["agregats"].format(nom="activite_horaire")).agg({"trajets": "sum"}).collect()[0][0]
    assert total == rapport.conservees
    # relancer le même mois écrase la partition sans doublons
    transformer_mois(spark, str(tmp_path / "lac"), "2024-03")
    assert spark.read.parquet(c["propre"]).count() == rapport.conservees
