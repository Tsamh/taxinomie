"""Lecture de la configuration : fichier YAML, surchargé par les variables d'environnement."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from dotenv import load_dotenv

CHEMIN_DEFAUT = Path(__file__).resolve().parent.parent / "config" / "taxinomie.yml"
FICHIER_ENV = Path(__file__).resolve().parent.parent / ".env"
FORMAT_MOIS = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


class ConfigError(ValueError):
    """Configuration invalide."""


@dataclass
class Config:
    mois: list[str] = field(default_factory=lambda: ["2024-01"])
    licences: list[str] = field(default_factory=lambda: ["HV0003"])
    url_trajets: str = "https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_{mois}.parquet"
    url_zones: str = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
    dossier_donnees: Path = Path("data")
    s3_bucket: str = "taxinomie"
    s3_prefixe_brut: str = "brut"
    s3_endpoint: str | None = None
    s3_region: str = "eu-west-3"
    entrepot_url: str | None = field(default=None, repr=False)  # contient le mot de passe : jamais affichée
    redshift_iam_role: str | None = None


def _liste(valeur) -> list[str]:
    if valeur is None:
        return []
    if isinstance(valeur, str):
        return [v.strip() for v in valeur.split(",") if v.strip()]
    return [str(v).strip() for v in valeur]


def charger_config(chemin: str | Path | None = None, env: dict | None = None) -> Config:
    if env is None:
        # les variables déjà définies (Docker, CI) priment sur le fichier .env
        load_dotenv(FICHIER_ENV)
        env = os.environ
    chemin = Path(chemin) if chemin else CHEMIN_DEFAUT
    try:
        brut = yaml.safe_load(chemin.read_text(encoding="utf-8")) or {} if chemin.exists() else {}
    except yaml.YAMLError as exc:
        raise ConfigError(f"fichier de configuration illisible : {chemin} ({exc})") from exc
    source, s3 = brut.get("source") or {}, brut.get("s3") or {}

    mois = _liste(env.get("MOIS")) or _liste(brut.get("mois")) or ["2024-01"]
    invalides = [m for m in mois if not FORMAT_MOIS.match(m)]
    if invalides:
        raise ConfigError(f"mois invalides (format AAAA-MM attendu) : {invalides}")
    licences = _liste(env.get("LICENCES")) if env.get("LICENCES") is not None else _liste(brut.get("licences"))

    defaut = Config()
    return Config(
        mois=mois,
        licences=licences,
        url_trajets=source.get("url_trajets") or defaut.url_trajets,
        url_zones=source.get("url_zones") or defaut.url_zones,
        dossier_donnees=Path(env.get("DOSSIER_DONNEES") or brut.get("dossier_donnees") or "data"),
        s3_bucket=env.get("S3_BUCKET") or s3.get("bucket") or defaut.s3_bucket,
        s3_prefixe_brut=(s3.get("prefixe_brut") or defaut.s3_prefixe_brut).strip("/"),
        s3_endpoint=env.get("S3_ENDPOINT") or s3.get("endpoint") or None,
        s3_region=env.get("AWS_REGION") or s3.get("region") or defaut.s3_region,
        entrepot_url=env.get("ENTREPOT_URL") or None,
        redshift_iam_role=env.get("REDSHIFT_IAM_ROLE") or None,
    )
