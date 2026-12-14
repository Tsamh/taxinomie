import pandas as pd
import pyarrow.parquet as pq
import pytest
import requests

from taxinomie import extract
from taxinomie.demo import generer
from taxinomie.extract import ExtractError, cle_trajets, extraire_mois, filtrer_licences, telecharger


class Reponse:
    def __init__(self, contenu=b"", statut=200):
        self.contenu, self.status_code = contenu, statut

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def iter_content(self, taille):
        for i in range(0, len(self.contenu), 4):
            yield self.contenu[i:i + 4]


class Session:
    def __init__(self, reponse):
        self.reponse, self.urls = reponse, []

    def get(self, url, **kw):
        self.urls.append(url)
        if isinstance(self.reponse, Exception):
            raise self.reponse
        return self.reponse


def test_telechargement_complet(tmp_path):
    dest = telecharger("http://x/f.parquet", tmp_path / "f.parquet", Session(Reponse(b"0123456789")))
    assert dest.read_bytes() == b"0123456789"
    assert not (tmp_path / "f.parquet.partiel").exists()


def test_mois_non_publie(tmp_path):
    with pytest.raises(ExtractError, match="non publié"):
        telecharger("http://x/f", tmp_path / "f", Session(Reponse(statut=404)))


def test_erreur_reseau(tmp_path):
    with pytest.raises(ExtractError, match="impossible"):
        telecharger("http://x/f", tmp_path / "f", Session(requests.ConnectionError("coupé")))
    assert not (tmp_path / "f").exists()


def test_filtrage_uber_et_colonnes(tmp_path):
    chemins = generer(tmp_path, nb=3000)
    sortie = tmp_path / "filtre.parquet"
    lignes = filtrer_licences(chemins["trajets"], sortie, ["HV0003"])
    table = pd.read_parquet(sortie)
    assert len(table) == lignes > 0
    assert set(table["hvfhs_license_num"]) == {"HV0003"}
    assert "dispatching_base_num" not in table.columns
    assert pq.ParquetFile(sortie).metadata.row_group(0).column(0).compression == "ZSTD"


def test_sans_filtre_toutes_les_plateformes(tmp_path):
    chemins = generer(tmp_path, nb=1000)
    lignes = filtrer_licences(chemins["trajets"], tmp_path / "f.parquet", [])
    assert lignes == len(pd.read_parquet(chemins["trajets"]))


def test_colonnes_obligatoires(tmp_path):
    f = tmp_path / "mauvais.parquet"
    pd.DataFrame({"hvfhs_license_num": ["HV0003"], "trip_miles": [1.0]}).to_parquet(f)
    with pytest.raises(ExtractError, match="colonnes absentes"):
        filtrer_licences(f, tmp_path / "s.parquet", ["HV0003"])


def test_depot_partitionne_puis_ignore(cfg, stockage, tmp_path):
    chemins = generer(tmp_path / "demo", mois="2024-02", nb=500)
    r1 = extraire_mois(cfg, "2024-02", stockage, fichier_local=chemins["trajets"])
    assert r1["lignes"] > 0 and not r1["ignore"]
    assert stockage.lister() == ["brut/trajets/annee=2024/mois=02/trajets.parquet"]
    assert cle_trajets(cfg, "2024-02") in stockage.lister()
    r2 = extraire_mois(cfg, "2024-02", stockage, fichier_local=chemins["trajets"])
    assert r2["ignore"]


def test_executer_telecharge_zones_et_mois(cfg, stockage, tmp_path, monkeypatch):
    chemins = generer(tmp_path / "demo", nb=300)
    fichiers = {"zone": chemins["zones"], "fhvhv": chemins["trajets"]}

    def faux_telecharger(url, destination, session=None, timeout=60):
        destination.parent.mkdir(parents=True, exist_ok=True)
        source = fichiers["zone"] if "zone" in url else fichiers["fhvhv"]
        destination.write_bytes(source.read_bytes())
        return destination

    monkeypatch.setattr(extract, "telecharger", faux_telecharger)
    resultats = extract.executer(cfg, stockage)
    assert resultats[0]["mois"] == "2024-01" and resultats[0]["lignes"] > 0
    assert "brut/zones/taxi_zone_lookup.csv" in stockage.lister()
