"""Enchaînement complet d'un ou plusieurs mois : extraction, transformation, chargement, rapport.

Chaque étape est une fonction réutilisée telle quelle par les blocs Mage.

Utilisation :
    python -m taxinomie.pipeline --mois 2024-01     # données réelles de la TLC, via S3/MinIO
    python -m taxinomie.pipeline --demo             # trajets simulés, lac sur disque (ni S3 ni réseau)
"""
from __future__ import annotations

import argparse
import logging
import shutil
from dataclasses import asdict
from datetime import date
from pathlib import Path

from . import demo, extract, load, rapport, transform
from .config import FORMAT_MOIS, Config, ConfigError, charger_config

log = logging.getLogger("taxinomie")
NOTE_DEMO = "Données simulées pour la démonstration."
DELAI_PUBLICATION = 2  # la TLC publie un mois avec environ deux mois de retard


def mois_a_traiter(jour: date, mois: str | None = None) -> str:
    """Mois demandé explicitement, sinon le dernier que la TLC a dû publier à la date `jour`."""
    if mois:
        if not FORMAT_MOIS.match(mois):
            raise ConfigError(f"mois invalide (format AAAA-MM attendu) : {mois}")
        return mois
    rang = jour.year * 12 + jour.month - 1 - DELAI_PUBLICATION
    return f"{rang // 12}-{rang % 12 + 1:02d}"


def etape_extraction(cfg: Config, mois: str, racine: str | None = None, avec_demo: bool = False,
                     stockage=None) -> str:
    """Dépose un mois brut dans le lac. Avec `avec_demo`, les trajets sont simulés."""
    if not avec_demo:
        if racine:
            raise ValueError("un lac local n'est possible qu'avec les données de démonstration")
        stockage = stockage or extract.StockageS3(cfg)
        stockage.preparer()
        extract.extraire_zones(cfg, stockage)
        extract.extraire_mois(cfg, mois, stockage)
        return mois
    fichiers = demo.generer(Path(cfg.dossier_donnees) / "demo", mois)
    if racine:
        cibles = transform.chemins(racine, mois)
        for cle, source in fichiers.items():
            Path(cibles[cle]).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(source, cibles[cle])
    else:
        stockage = stockage or extract.StockageS3(cfg)
        stockage.preparer()
        extract.extraire_zones(cfg, stockage, fichier_local=fichiers["zones"])
        extract.extraire_mois(cfg, mois, stockage, forcer=True, fichier_local=fichiers["trajets"])
    return mois


def etape_transformation(cfg: Config, mois: str, racine: str | None = None) -> dict:
    """Nettoie, enrichit et agrège un mois ; renvoie le rapport de nettoyage."""
    spark = transform.session_spark(cfg, s3=racine is None)
    try:
        return asdict(transform.transformer_mois(spark, racine or f"s3a://{cfg.s3_bucket}", mois))
    finally:
        spark.stop()


def etape_chargement(cfg: Config, mois: str, racine: str | None = None, stockage=None) -> dict[str, int]:
    return load.executer(cfg, [mois], racine, stockage)[mois]


def executer(cfg: Config, avec_demo: bool = False, racine: str | None = None) -> list[Path]:
    rapports = []
    for mois in cfg.mois:
        etape_extraction(cfg, mois, racine, avec_demo)
        etape_transformation(cfg, mois, racine)
        etape_chargement(cfg, mois, racine)
        rapports.append(rapport.generer(cfg, mois, note=NOTE_DEMO if avec_demo else ""))
    return rapports


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Pipeline complet des trajets VTC")
    parser.add_argument("--mois", action="append", help="mois AAAA-MM (remplace la configuration)")
    parser.add_argument("--demo", action="store_true", help="trajets simulés et lac local dans data/lac-demo")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    cfg = charger_config()
    if args.mois:
        cfg.mois = args.mois
    try:
        executer(cfg, args.demo, str(Path(cfg.dossier_donnees) / "lac-demo") if args.demo else None)
    except (extract.ExtractError, load.LoadError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
