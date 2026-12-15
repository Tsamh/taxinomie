"""Chargement du lac (trajets propres et agrégats) dans l'entrepôt : Amazon Redshift, ou PostgreSQL en local.

Chaque table passe par une table temporaire calquée sur les fichiers Parquet, puis le mois est remplacé :
tout le mois est chargé dans une seule transaction, relancer un mois ne crée donc jamais de doublons et un
échec laisse l'ancienne version intacte.

Deux façons d'alimenter la table temporaire :
- Redshift (REDSHIFT_IAM_ROLE renseigné) : COPY direct des fichiers Parquet depuis S3 ;
- PostgreSQL : lecture des Parquet par lots et COPY FROM STDIN.

Utilisation :
    python -m taxinomie.load --mois 2024-01                      # depuis S3/MinIO
    python -m taxinomie.load --mois 2024-01 --racine data/lac    # depuis un lac local
"""
from __future__ import annotations

import argparse
import io
import logging
import re
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from .config import Config, charger_config
from .stockage import StockageS3

log = logging.getLogger("taxinomie")
SCHEMA_SQL = Path(__file__).resolve().parent.parent / "sql" / "schema.sql"
TAILLE_LOT = 200_000

_INDICATEURS = {c: c for c in ("trajets", "duree_moyenne_min", "distance_moyenne_miles",
                               "attente_moyenne_min", "prix_moyen")}
# table de l'entrepôt -> (dossier du lac, {colonne de l'entrepôt: colonne Parquet})
TABLES: dict[str, tuple[str, dict[str, str]]] = {
    "fait_trajets": ("propre/trajets", {
        "demande_le": "request_datetime", "prise_en_charge_le": "pickup_datetime", "depose_le": "dropoff_datetime",
        "date_trajet": "date_trajet", "heure": "heure", "jour_semaine": "jour_semaine", "week_end": "week_end",
        "zone_depart_id": "PULocationID", "zone_arrivee_id": "DOLocationID", "distance_miles": "trip_miles",
        "duree_min": "duree_min", "vitesse_mph": "vitesse_mph", "attente_min": "attente_min",
        "prix_base": "base_passenger_fare", "pourboire": "tips", "pct_pourboire": "pct_pourboire",
        "prix_total": "prix_total", "remuneration_chauffeur": "driver_pay", "partage_demande": "partage_demande",
        "aeroport": "aeroport"}),
    "agg_activite_horaire": ("agregats/activite_horaire", {
        "jour_semaine": "jour_semaine", "nom_jour": "nom_jour", "heure": "heure", **_INDICATEURS,
        "vitesse_moyenne_mph": "vitesse_moyenne_mph"}),
    "agg_zones": ("agregats/zones", {
        "sens": "sens", "location_id": "location_id", "arrondissement": "arrondissement", "zone": "zone",
        **_INDICATEURS}),
    "agg_trajets_frequents": ("agregats/trajets_frequents", {
        "rang": "rang", "zone_depart": "zone_depart", "zone_arrivee": "zone_arrivee", **_INDICATEURS}),
    "agg_activite_quotidienne": ("agregats/activite_quotidienne", {
        "date_trajet": "date_trajet", "jour_semaine": "jour_semaine", "nom_jour": "nom_jour", "week_end": "week_end",
        **_INDICATEURS, "chiffre_affaires": "chiffre_affaires", "pourboire_moyen_pct": "pourboire_moyen_pct"}),
    "agg_trajets_extremes": ("agregats/trajets_extremes", {
        "categorie": "categorie", "rang": "rang", "prise_en_charge_le": "pickup_datetime",
        "zone_depart": "zone_depart", "zone_arrivee": "zone_arrivee", "distance_miles": "trip_miles",
        "duree_min": "duree_min", "prix_total": "prix_total"}),
}


class LoadError(RuntimeError):
    """Chargement impossible ou incohérent."""


# --- Lecture du lac ---------------------------------------------------------------------------------

class Lac:
    """Lac de données : dossier local, ou bucket S3 (fichiers rapatriés à la demande dans un dossier temporaire)."""

    def __init__(self, racine: str, stockage: StockageS3 | None = None, cache: str | Path | None = None):
        self.racine = racine.rstrip("/")
        self.stockage = stockage
        self.cache = Path(cache) if cache else None

    def parquets(self, prefixe: str) -> list[Path]:
        if self.stockage is None:
            fichiers = sorted((Path(self.racine) / prefixe).glob("*.parquet"))
        else:
            cles = [c for c in self.stockage.lister(prefixe + "/") if c.endswith(".parquet")]
            fichiers = [self.stockage.rapatrier(c, self.cache / c) for c in cles]
        if not fichiers:
            raise LoadError(f"aucun fichier Parquet dans {self.racine}/{prefixe} : la transformation a-t-elle tourné ?")
        return fichiers

    def zones(self) -> Path:
        cle = "brut/zones/taxi_zone_lookup.csv"
        if self.stockage is None:
            return Path(self.racine) / cle
        return self.stockage.rapatrier(cle, self.cache / cle)


def _partition(mois: str) -> str:
    annee, m = mois.split("-")
    return f"annee={annee}/mois={m}"


# --- Entrepôt ---------------------------------------------------------------------------------------

def lire_schema(redshift: bool) -> str:
    sql = SCHEMA_SQL.read_text(encoding="utf-8")
    return re.sub(r"/\*REDSHIFT (.*?)\*/", r"\1" if redshift else "", sql)


def type_sql(t: pa.DataType) -> str:
    """Type SQL d'une colonne Parquet, commun à PostgreSQL et à Redshift."""
    if pa.types.is_boolean(t):
        return "BOOLEAN"
    if pa.types.is_int64(t):
        return "BIGINT"
    if pa.types.is_integer(t):
        return "INTEGER"
    if pa.types.is_float32(t):
        return "REAL"
    if pa.types.is_floating(t):
        return "DOUBLE PRECISION"
    if pa.types.is_timestamp(t):
        return "TIMESTAMP"
    if pa.types.is_date(t):
        return "DATE"
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "VARCHAR(256)"
    raise LoadError(f"type Parquet non géré : {t}")


def _creer_temporaire(cur, nom: str, schema: pa.Schema) -> None:
    colonnes = ", ".join(f'"{c.name}" {type_sql(c.type)}' for c in schema)
    cur.execute(f"DROP TABLE IF EXISTS {nom}")
    cur.execute(f"CREATE TEMP TABLE {nom} ({colonnes})")


def _copier_lots(cur, nom: str, fichiers: list[Path], colonnes: list[str]) -> None:
    """COPY FROM STDIN, lot par lot : la mémoire reste bornée même avec des millions de trajets."""
    liste = ", ".join(f'"{c}"' for c in colonnes)
    for fichier in fichiers:
        for lot in pq.ParquetFile(fichier).iter_batches(TAILLE_LOT, columns=colonnes):
            tampon = io.BytesIO()
            # l'ordre des colonnes lues est celui du fichier : on impose celui de la commande COPY
            table = pa.Table.from_batches([lot]).select(colonnes)
            pacsv.write_csv(table, tampon, pacsv.WriteOptions(include_header=False))
            tampon.seek(0)
            cur.copy_expert(f"COPY {nom} ({liste}) FROM STDIN WITH (FORMAT csv)", tampon)


def commande_copy_s3(nom: str, bucket: str, prefixe: str, role: str) -> str:
    """COPY Redshift : les colonnes de la table doivent suivre l'ordre de celles du fichier Parquet."""
    for valeur in (bucket, prefixe, role):
        if "'" in valeur:
            raise LoadError(f"valeur invalide pour COPY : {valeur}")
    return f"COPY {nom} FROM 's3://{bucket}/{prefixe}/part-' IAM_ROLE '{role}' FORMAT AS PARQUET"


def charger_zones(cur, csv: Path) -> int:
    """Table des zones, remplacée à chaque chargement (référentiel de quelques centaines de lignes)."""
    options = pacsv.ConvertOptions(strings_can_be_null=True, null_values=["", "N/A"], column_types={
        "LocationID": pa.int32(), "Borough": pa.string(), "Zone": pa.string(), "service_zone": pa.string()})
    lignes = pacsv.read_csv(csv, convert_options=options).to_pylist()
    cur.execute("DELETE FROM dim_zone")
    cur.executemany("INSERT INTO dim_zone (location_id, arrondissement, zone, type_zone) VALUES (%s, %s, %s, %s)",
                    [(z["LocationID"], z["Borough"], z["Zone"], z["service_zone"]) for z in lignes])
    return len(lignes)


def charger_table(cur, table: str, mois: str, lac: Lac, role: str | None = None) -> int:
    """Remplace un mois dans une table ; vérifie que toutes les lignes des fichiers sont arrivées."""
    dossier, colonnes = TABLES[table]
    prefixe = f"{dossier}/{_partition(mois)}"
    fichiers = lac.parquets(prefixe)
    schema = pq.read_schema(fichiers[0])
    absentes = set(colonnes.values()) - set(schema.names)
    if absentes:
        raise LoadError(f"{table} : colonnes absentes des fichiers Parquet : {sorted(absentes)}")
    temporaire = f"tmp_{table}"
    if role:
        _creer_temporaire(cur, temporaire, schema)
        cur.execute(commande_copy_s3(temporaire, lac.stockage.bucket, prefixe, role))
    else:
        utiles = list(dict.fromkeys(colonnes.values()))
        _creer_temporaire(cur, temporaire, pa.schema([schema.field(c) for c in utiles]))
        _copier_lots(cur, temporaire, fichiers, utiles)

    cur.execute(f"DELETE FROM {table} WHERE mois = %s", (mois,))
    sources = ", ".join(f'"{c}"' for c in colonnes.values())
    cur.execute(f"INSERT INTO {table} (mois, {', '.join(colonnes)}) SELECT %s, {sources} FROM {temporaire}", (mois,))
    cur.execute(f"DROP TABLE {temporaire}")

    attendues = sum(pq.read_metadata(f).num_rows for f in fichiers)
    cur.execute(f"SELECT COUNT(*) FROM {table} WHERE mois = %s", (mois,))
    chargees = cur.fetchone()[0]
    if chargees != attendues:
        raise LoadError(f"{table} {mois} : {chargees} lignes chargées pour {attendues} attendues")
    return chargees


def controler(cur, mois: str) -> None:
    """Les agrégats doivent couvrir exactement les trajets du détail."""
    cur.execute("SELECT COUNT(*) FROM fait_trajets WHERE mois = %s", (mois,))
    detail = cur.fetchone()[0]
    if detail == 0:
        raise LoadError(f"{mois} : aucun trajet chargé")
    for table in ("agg_activite_horaire", "agg_activite_quotidienne"):
        cur.execute(f"SELECT SUM(trajets) FROM {table} WHERE mois = %s", (mois,))
        total = cur.fetchone()[0]
        if total != detail:
            raise LoadError(f"{table} {mois} : {total} trajets agrégés pour {detail} trajets détaillés")


def charger_mois(conn, lac: Lac, mois: str, role: str | None = None) -> dict[str, int]:
    """Charge toutes les tables d'un mois dans une seule transaction."""
    with conn, conn.cursor() as cur:  # `with conn` : commit si tout va bien, rollback sinon
        cur.execute(lire_schema(redshift=bool(role)))
        lignes = {"dim_zone": charger_zones(cur, lac.zones())}
        for table in TABLES:
            lignes[table] = charger_table(cur, table, mois, lac, role)
        controler(cur, mois)
        maintenant = datetime.now(timezone.utc).replace(tzinfo=None)
        cur.executemany("INSERT INTO journal_chargements (mois, nom_table, lignes, charge_le) VALUES (%s, %s, %s, %s)",
                        [(mois, t, n, maintenant) for t, n in lignes.items()])
    log.info("%s chargé : %s", mois, lignes)
    return lignes


@contextmanager
def connexion(cfg: Config):
    if not cfg.entrepot_url:
        raise LoadError("ENTREPOT_URL n'est pas renseignée (voir .env.example)")
    try:
        conn = psycopg2.connect(cfg.entrepot_url)
    except psycopg2.OperationalError as exc:
        raise LoadError(f"entrepôt injoignable : {str(exc).strip()}") from exc
    try:
        yield conn
    finally:
        conn.close()


def executer(cfg: Config, mois: list[str] | None = None, racine: str | None = None,
             stockage: StockageS3 | None = None) -> dict[str, dict[str, int]]:
    """Charge les mois demandés depuis S3/MinIO, ou depuis `racine` si un lac local est indiqué."""
    if racine and cfg.redshift_iam_role:
        raise LoadError("Redshift lit ses fichiers dans S3 : ne pas combiner un lac local et REDSHIFT_IAM_ROLE")
    with connexion(cfg) as conn, tempfile.TemporaryDirectory() as cache:
        if racine:
            lac = Lac(racine)
        else:
            lac = Lac(f"s3://{cfg.s3_bucket}", stockage or StockageS3(cfg), cache)
        return {m: charger_mois(conn, lac, m, cfg.redshift_iam_role) for m in mois or cfg.mois}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Chargement du lac dans l'entrepôt")
    parser.add_argument("--mois", action="append", help="mois AAAA-MM (remplace la configuration)")
    parser.add_argument("--racine", help="lac local (défaut : le bucket S3)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    try:
        executer(charger_config(), args.mois, args.racine)
    except LoadError as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
