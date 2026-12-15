import pytest

from taxinomie import config
from taxinomie.config import ConfigError, charger_config


def test_valeurs_du_fichier(tmp_path):
    f = tmp_path / "c.yml"
    f.write_text("mois: ['2024-02', '2024-03']\nlicences: [HV0003]\ns3: {bucket: b1}\n", encoding="utf-8")
    cfg = charger_config(f, env={})
    assert cfg.mois == ["2024-02", "2024-03"] and cfg.licences == ["HV0003"] and cfg.s3_bucket == "b1"
    assert cfg.s3_endpoint is None


def test_env_prioritaire(tmp_path):
    f = tmp_path / "c.yml"
    f.write_text("mois: ['2024-02']\n", encoding="utf-8")
    cfg = charger_config(f, env={"MOIS": "2023-11, 2023-12", "S3_ENDPOINT": "http://minio:9000", "LICENCES": ""})
    assert cfg.mois == ["2023-11", "2023-12"]
    assert cfg.s3_endpoint == "http://minio:9000"
    assert cfg.licences == []  # vide = toutes les plateformes


@pytest.mark.parametrize("mois", ["2024-13", "24-01", "janvier"])
def test_mois_invalide(tmp_path, mois):
    with pytest.raises(ConfigError):
        charger_config(tmp_path / "absent.yml", env={"MOIS": mois})


def test_yaml_illisible(tmp_path):
    f = tmp_path / "c.yml"
    f.write_text("mois: [\n", encoding="utf-8")
    with pytest.raises(ConfigError):
        charger_config(f, env={})


def test_fichier_env_lu_sans_ecraser_l_environnement(tmp_path, monkeypatch):
    fichier = tmp_path / ".env"
    fichier.write_text("MOIS=2023-05\nS3_BUCKET=du-fichier\nENTREPOT_URL=postgresql://u:secret@h/b\n", encoding="utf-8")
    monkeypatch.setattr(config, "FICHIER_ENV", fichier)
    # setenv puis delenv : monkeypatch retire ensuite les valeurs chargées depuis le fichier
    for cle in ("MOIS", "ENTREPOT_URL"):
        monkeypatch.setenv(cle, "x")
        monkeypatch.delenv(cle)
    monkeypatch.setenv("S3_BUCKET", "du-systeme")
    cfg = charger_config(tmp_path / "absent.yml")
    assert cfg.mois == ["2023-05"] and cfg.s3_bucket == "du-systeme"
    assert "secret" not in repr(cfg)
