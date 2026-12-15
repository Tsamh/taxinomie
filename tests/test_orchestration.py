"""Cohérence du projet Mage et de Docker Compose, sans installer Mage."""
import ast
import re
from pathlib import Path

import yaml

RACINE = Path(__file__).resolve().parent.parent
PIPELINE = RACINE / "orchestration" / "pipelines" / "trajets_mensuels"
DOSSIERS = {"data_loader": "data_loaders", "transformer": "transformers", "data_exporter": "data_exporters"}


def _yaml(chemin):
    return yaml.safe_load(chemin.read_text(encoding="utf-8"))


def test_blocs_presents_et_enchaines():
    blocs = {b["uuid"]: b for b in _yaml(PIPELINE / "metadata.yaml")["blocks"]}
    assert list(blocs) == ["extraire_trajets", "transformer_trajets", "charger_entrepot", "publier_rapport"]
    for nom, bloc in blocs.items():
        source = RACINE / "orchestration" / DOSSIERS[bloc["type"]] / f"{nom}.py"
        fonctions = [n for n in ast.parse(source.read_text(encoding="utf-8")).body if isinstance(n, ast.FunctionDef)]
        decorateurs = [d.id for f in fonctions for d in f.decorator_list]
        assert decorateurs.count(bloc["type"]) == 1, nom
        for suivant in bloc["downstream_blocks"]:
            assert nom in blocs[suivant]["upstream_blocks"]


def test_declencheur_mensuel():
    declencheur, = _yaml(PIPELINE / "triggers.yaml")["triggers"]
    assert declencheur["pipeline_uuid"] == "trajets_mensuels" and declencheur["status"] == "active"
    assert re.fullmatch(r"\d+ \d+ \d+ \* \*", declencheur["schedule_interval"])


def test_compose_sans_secret_en_dur():
    services = _yaml(RACINE / "docker-compose.yml")["services"]
    for service in services.values():
        for cle, valeur in service.get("environment", {}).items():
            if "PASSWORD" in cle or "SECRET" in cle:
                assert str(valeur).startswith("${"), cle
        assert all(p.startswith("127.0.0.1:") for p in service.get("ports", []))
