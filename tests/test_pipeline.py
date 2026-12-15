"""Pipeline de démonstration complet, du lac local au rapport (Spark et PostgreSQL réels)."""
from datetime import date

import pytest

pgserver = pytest.importorskip("pgserver")
pytest.importorskip("pyspark")

from taxinomie import demo, pipeline  # noqa: E402
from taxinomie.config import Config, ConfigError  # noqa: E402
from taxinomie.load import LoadError  # noqa: E402
from taxinomie.rapport import generer  # noqa: E402


@pytest.fixture
def cfg(tmp_path):
    serveur = pgserver.get_server(tmp_path / "pg")
    yield Config(mois=["2024-02"], dossier_donnees=tmp_path / "data", entrepot_url=serveur.get_uri())
    serveur.cleanup()


def test_demo_de_bout_en_bout(cfg, spark, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(spark, "stop", lambda: None)          # session partagée par toute la suite de tests
    monkeypatch.setattr(pipeline.transform, "session_spark", lambda *a, **k: spark)
    generation = demo.generer
    monkeypatch.setattr(demo, "generer", lambda dossier, mois: generation(dossier, mois, nb=2000))
    chemin, = pipeline.executer(cfg, avec_demo=True, racine=str(tmp_path / "lac"))
    html = chemin.read_text(encoding="utf-8")
    assert chemin.name == "trajets-2024-02.html"
    assert "février 2024" in html and pipeline.NOTE_DEMO in html
    with pytest.raises(LoadError, match="2023-01"):
        generer(cfg, "2023-01")


def test_lac_local_reserve_a_la_demo(cfg, tmp_path):
    with pytest.raises(ValueError):
        pipeline.etape_extraction(cfg, "2024-02", str(tmp_path))


@pytest.mark.parametrize("jour, attendu", [(date(2024, 5, 5), "2024-03"), (date(2024, 2, 5), "2023-12"),
                                           (date(2024, 1, 31), "2023-11"), (date(2024, 3, 1), "2024-01")])
def test_dernier_mois_publie(jour, attendu):
    assert pipeline.mois_a_traiter(jour) == attendu


def test_mois_explicite():
    assert pipeline.mois_a_traiter(date(2024, 5, 5), "2022-07") == "2022-07"
    with pytest.raises(ConfigError):
        pipeline.mois_a_traiter(date(2024, 5, 5), "07-2022")
