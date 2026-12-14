"""Extraction : fichiers mensuels de trajets VTC de la TLC (New York) vers le stockage objet brut.

Les trajets sont filtrés sur la licence choisie (HV0003 = Uber) puis déposés en Parquet, partitionnés
par mois : brut/trajets/annee=2024/mois=01/trajets.parquet. La table des zones est déposée à part.
Un mois déjà présent dans le bucket n'est pas retéléchargé (sauf --forcer).
"""
from __future__ import annotations

import argparse
import logging
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

from .config import Config, charger_config
from .stockage import StockageS3

log = logging.getLogger("taxinomie")
TAILLE_BLOC = 1 << 20

COLONNES = [
    "hvfhs_license_num", "request_datetime", "on_scene_datetime", "pickup_datetime", "dropoff_datetime",
    "PULocationID", "DOLocationID", "trip_miles", "trip_time", "base_passenger_fare", "tolls", "bcf",
    "sales_tax", "congestion_surcharge", "airport_fee", "tips", "driver_pay",
    "shared_request_flag", "shared_match_flag", "wav_request_flag",
]


class ExtractError(RuntimeError):
    """Téléchargement ou lecture impossible."""


def cle_trajets(cfg: Config, mois: str) -> str:
    annee, m = mois.split("-")
    return f"{cfg.s3_prefixe_brut}/trajets/annee={annee}/mois={m}/trajets.parquet"


def cle_zones(cfg: Config) -> str:
    return f"{cfg.s3_prefixe_brut}/zones/taxi_zone_lookup.csv"


def telecharger(url: str, destination: Path, session=None, timeout: int = 60) -> Path:
    """Téléchargement en flux vers un fichier temporaire, renommé seulement une fois complet."""
    session = session or requests.Session()
    destination.parent.mkdir(parents=True, exist_ok=True)
    partiel = destination.with_suffix(destination.suffix + ".partiel")
    try:
        with session.get(url, stream=True, timeout=timeout) as rep:
            if rep.status_code == 404:
                raise ExtractError(f"fichier non publié : {url}")
            rep.raise_for_status()
            with open(partiel, "wb") as f:
                for bloc in rep.iter_content(TAILLE_BLOC):
                    f.write(bloc)
    except requests.RequestException as exc:
        raise ExtractError(f"téléchargement impossible : {url} ({exc})") from exc
    partiel.replace(destination)
    log.info("téléchargé : %s", destination)
    return destination


def filtrer_licences(source: Path, destination: Path, licences: list[str]) -> int:
    """Garde les colonnes utiles et les trajets des licences voulues ; renvoie le nombre de lignes."""
    fichier = pq.ParquetFile(source)
    colonnes = [c for c in COLONNES if c in fichier.schema_arrow.names]
    manquantes = {"pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID"} - set(colonnes)
    if manquantes:
        raise ExtractError(f"colonnes absentes du fichier {source.name} : {sorted(manquantes)}")
    ecrivain, total = None, 0
    try:
        for i in range(fichier.num_row_groups):  # groupe par groupe : mémoire bornée
            table = fichier.read_row_group(i, columns=colonnes)
            table = _microsecondes(table)
            if licences:
                table = table.filter(pc.is_in(table["hvfhs_license_num"], value_set=pa.array(licences, type=pa.string())))
            if ecrivain is None:
                ecrivain = pq.ParquetWriter(destination, table.schema, compression="zstd")
            ecrivain.write_table(table)
            total += table.num_rows
    finally:
        if ecrivain is not None:
            ecrivain.close()
    return total


def _microsecondes(table: pa.Table) -> pa.Table:
    """Horodatages ramenés à la microseconde : Spark ne lit pas les TIMESTAMP(NANOS) Parquet."""
    for i, champ in enumerate(table.schema):
        if pa.types.is_timestamp(champ.type) and champ.type.unit == "ns":
            table = table.set_column(i, champ.name, pc.cast(table[champ.name], pa.timestamp("us", champ.type.tz),
                                                             safe=False))
    return table


def extraire_mois(cfg: Config, mois: str, stockage: StockageS3, session=None, forcer: bool = False,
                  fichier_local: Path | None = None) -> dict:
    """Télécharge (ou lit `fichier_local`), filtre et dépose un mois de trajets."""
    cle = cle_trajets(cfg, mois)
    if not forcer and stockage.existe(cle):
        log.info("%s déjà présent dans le bucket : ignoré", mois)
        return {"mois": mois, "lignes": 0, "ignore": True}
    dossier = Path(cfg.dossier_donnees) / "brut"
    brut = fichier_local or telecharger(cfg.url_trajets.format(mois=mois), dossier / f"fhvhv_{mois}.parquet", session)
    filtre = dossier / f"trajets_{mois}.parquet"
    filtre.parent.mkdir(parents=True, exist_ok=True)
    lignes = filtrer_licences(Path(brut), filtre, cfg.licences)
    stockage.deposer(filtre, cle)
    log.info("%s : %d trajets déposés", mois, lignes)
    return {"mois": mois, "lignes": lignes, "ignore": False}


def extraire_zones(cfg: Config, stockage: StockageS3, session=None, fichier_local: Path | None = None) -> str:
    dest = Path(cfg.dossier_donnees) / "brut" / "taxi_zone_lookup.csv"
    source = fichier_local or telecharger(cfg.url_zones, dest, session)
    return stockage.deposer(source, cle_zones(cfg))


def executer(cfg: Config, stockage: StockageS3 | None = None, session=None, forcer: bool = False) -> list[dict]:
    stockage = stockage or StockageS3(cfg)
    stockage.preparer()
    extraire_zones(cfg, stockage, session)
    return [extraire_mois(cfg, m, stockage, session, forcer) for m in cfg.mois]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Extraction des trajets TLC vers S3")
    parser.add_argument("--mois", action="append", help="mois AAAA-MM (remplace la configuration)")
    parser.add_argument("--forcer", action="store_true", help="redéposer les mois déjà présents")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    cfg = charger_config()
    if args.mois:
        cfg.mois = args.mois
    try:
        executer(cfg, forcer=args.forcer)
    except ExtractError as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
