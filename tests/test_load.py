"""Chargement dans un vrai PostgreSQL embarqué (pgserver), à partir d'un lac produit par la transformation."""
import shutil

import pytest

pgserver = pytest.importorskip("pgserver")
pytest.importorskip("pyspark")
import psycopg2  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from taxinomie import load  # noqa: E402
from taxinomie.config import Config  # noqa: E402
from taxinomie.demo import generer  # noqa: E402
from taxinomie.transform import chemins, transformer_mois  # noqa: E402

MOIS = "2024-03"


@pytest.fixture(scope="module")
def serveur(tmp_path_factory):
    s = pgserver.get_server(tmp_path_factory.mktemp("pg"))
    yield s
    s.cleanup()


@pytest.fixture
def url(serveur):
    """Base neuve à chaque test."""
    serveur.psql("DROP DATABASE IF EXISTS essai WITH (FORCE)")
    serveur.psql("CREATE DATABASE essai")
    return serveur.get_uri("essai")


@pytest.fixture(scope="module")
def lac_modele(spark, tmp_path_factory):
    """Lac local avec un mois transformé ; renvoie (racine, rapport)."""
    racine = tmp_path_factory.mktemp("lac")
    demo = generer(tmp_path_factory.mktemp("demo"), mois=MOIS, nb=3000)
    c = chemins(str(racine), MOIS)
    for cle in ("trajets", "zones"):
        dest = racine / c[cle][len(str(racine)) + 1:]
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(demo[cle], dest)
    return racine, transformer_mois(spark, str(racine), MOIS)


@pytest.fixture
def lac(lac_modele, tmp_path):
    racine, rapport = lac_modele
    return shutil.copytree(racine, tmp_path / "lac"), rapport


def _lire(url, sql):
    conn = psycopg2.connect(url)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()
    finally:
        conn.close()


def test_chargement_complet_et_idempotent(lac, url):
    racine, rapport = lac
    cfg = Config(mois=[MOIS], entrepot_url=url)
    lignes = load.executer(cfg, racine=str(racine))[MOIS]
    assert lignes["fait_trajets"] == rapport.conservees
    assert lignes["dim_zone"] == 14
    assert load.executer(cfg, racine=str(racine))[MOIS] == lignes      # relance : mêmes volumes
    assert _lire(url, "SELECT COUNT(*) FROM fait_trajets") == [(rapport.conservees,)]
    assert _lire(url, "SELECT COUNT(*) FROM journal_chargements") == [(2 * len(lignes),)]


def test_valeurs_et_vues(lac, url):
    racine, rapport = lac
    load.executer(Config(mois=[MOIS], entrepot_url=url), racine=str(racine))
    # détail : durée cohérente avec les horodatages, heure locale préservée
    assert _lire(url, """SELECT COUNT(*) FROM fait_trajets
        WHERE ABS(EXTRACT(EPOCH FROM depose_le - prise_en_charge_le) / 60 - duree_min) > 0.01
           OR EXTRACT(HOUR FROM prise_en_charge_le) <> heure""") == [(0,)]
    (mois, trajets, part_we), = _lire(url, "SELECT mois, trajets, part_week_end FROM v_synthese_mensuelle")
    assert (mois, trajets) == (MOIS, rapport.conservees) and 0 < part_we < 1
    assert _lire(url, "SELECT SUM(solde), SUM(passages) FROM v_zones_bilan") == [(0, 2 * rapport.conservees)]
    rangs = _lire(url, "SELECT rang, indice_affluence FROM v_pics_horaires ORDER BY rang LIMIT 1")
    assert rangs[0][0] == 1 and rangs[0][1] > 1
    # "N/A" du référentiel TLC devient une valeur nulle
    assert _lire(url, "SELECT arrondissement FROM dim_zone WHERE location_id = 265") == [(None,)]


def test_echec_conserve_la_version_precedente(lac, url):
    racine, rapport = lac
    cfg = Config(mois=[MOIS], entrepot_url=url)
    load.executer(cfg, racine=str(racine))
    # agrégat incohérent avec le détail : tout le mois est annulé
    dossier = racine / "agregats/activite_quotidienne/annee=2024/mois=03"
    fichier = next(dossier.glob("*.parquet"))
    pq.write_table(pq.read_table(fichier).slice(1), fichier)
    with pytest.raises(load.LoadError, match="agg_activite_quotidienne"):
        load.executer(cfg, racine=str(racine))
    assert _lire(url, "SELECT SUM(trajets) FROM agg_activite_quotidienne") == [(rapport.conservees,)]


def test_mois_absent(lac, url):
    with pytest.raises(load.LoadError, match="aucun fichier Parquet"):
        load.executer(Config(entrepot_url=url), ["2024-04"], str(lac[0]))


def test_chargement_depuis_s3(lac, url, stockage):
    racine, rapport = lac
    for f in racine.rglob("*"):
        if f.is_file() and not f.name.startswith((".", "_")):
            stockage.deposer(f, f.relative_to(racine).as_posix())
    lignes = load.executer(Config(mois=[MOIS], entrepot_url=url), stockage=stockage)[MOIS]
    assert lignes["fait_trajets"] == rapport.conservees


def test_copy_redshift():
    sql = load.commande_copy_s3("tmp_x", "lac", "propre/trajets/annee=2024/mois=01", "arn:aws:iam::123456789012:role/r")
    assert sql == ("COPY tmp_x FROM 's3://lac/propre/trajets/annee=2024/mois=01/part-' "
                   "IAM_ROLE 'arn:aws:iam::123456789012:role/r' FORMAT AS PARQUET")
    with pytest.raises(load.LoadError):
        load.commande_copy_s3("tmp_x", "lac", "a'b", "r")


def test_schema_selon_le_moteur():
    assert "SORTKEY (prise_en_charge_le)" in load.lire_schema(redshift=True)
    assert "/*REDSHIFT" not in load.lire_schema(redshift=True)
    assert "SORTKEY" not in load.lire_schema(redshift=False)


def test_types_sql():
    assert load.type_sql(pa.int32()) == "INTEGER" and load.type_sql(pa.timestamp("us")) == "TIMESTAMP"
    with pytest.raises(load.LoadError):
        load.type_sql(pa.list_(pa.int32()))


def test_entrepot_non_configure():
    with pytest.raises(load.LoadError, match="ENTREPOT_URL"):
        load.executer(Config())
