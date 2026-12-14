"""Jeu de démonstration hors ligne : trajets VTC simulés au format des fichiers TLC (fhvhv).

Sert à lancer le pipeline complet sans télécharger les fichiers réels (plusieurs centaines de Mo par mois).
La génération est déterministe et reproduit des tendances réalistes : pointes du matin et du soir,
nuits du week-end chargées, trajets plus longs vers les aéroports, quelques lignes à nettoyer.

Utilisation :
    python -m taxinomie.demo                        # data/demo/fhvhv_2024-01.parquet + zones
    python -m taxinomie.demo --mois 2024-02 --trajets 50000
"""
from __future__ import annotations

import argparse
import calendar
from pathlib import Path

import numpy as np
import pandas as pd

ZONES = [
    (1, "EWR", "Newark Airport", "EWR"),
    (43, "Manhattan", "Central Park", "Yellow Zone"),
    (48, "Manhattan", "Clinton East", "Yellow Zone"),
    (61, "Brooklyn", "Crown Heights North", "Boro Zone"),
    (79, "Manhattan", "East Village", "Yellow Zone"),
    (132, "Queens", "JFK Airport", "Airports"),
    (138, "Queens", "LaGuardia Airport", "Airports"),
    (161, "Manhattan", "Midtown Center", "Yellow Zone"),
    (181, "Brooklyn", "Park Slope", "Boro Zone"),
    (230, "Manhattan", "Times Sq/Theatre District", "Yellow Zone"),
    (236, "Manhattan", "Upper East Side North", "Yellow Zone"),
    (255, "Brooklyn", "Williamsburg (North Side)", "Boro Zone"),
    (238, "Manhattan", "Upper West Side North", "Yellow Zone"),
    (265, "N/A", "Outside of NYC", "N/A"),
]
AEROPORTS = {1, 132, 138}
# poids horaires (0h -> 23h) : creux de nuit, pointes 8h et 18h
POIDS_HEURES = np.array([3, 2, 1.5, 1, 1, 1.5, 3, 5, 7, 6, 5, 5, 5.5, 5.5, 6, 6.5, 7, 8, 8.5, 7.5, 6.5, 6, 5.5, 4.5])


def zones_csv(chemin: str | Path) -> Path:
    chemin = Path(chemin)
    chemin.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(ZONES, columns=["LocationID", "Borough", "Zone", "service_zone"]).to_csv(chemin, index=False)
    return chemin


def generer_trajets(mois: str = "2024-01", nb: int = 20000, graine: int = 2024) -> pd.DataFrame:
    rng = np.random.default_rng(graine)
    annee, m = map(int, mois.split("-"))
    jours = calendar.monthrange(annee, m)[1]
    jour = rng.integers(0, jours, nb)
    debut = pd.Timestamp(year=annee, month=m, day=1)
    dates = debut + pd.to_timedelta(jour, unit="D")
    week_end = dates.dayofweek >= 5
    poids = POIDS_HEURES / POIDS_HEURES.sum()
    heure = rng.choice(24, nb, p=poids)
    # le week-end, une partie des trajets glisse vers la nuit
    nuit = week_end & (rng.random(nb) < 0.25)
    heure = np.where(nuit, rng.choice([22, 23, 0, 1, 2], nb), heure)
    prise = dates + pd.to_timedelta(heure, unit="h") + pd.to_timedelta(rng.integers(0, 3600, nb), unit="s")

    ids = np.array([z[0] for z in ZONES if z[0] != 265])
    depart = rng.choice(ids, nb)
    arrivee = rng.choice(ids, nb)
    vers_aeroport = np.isin(arrivee, list(AEROPORTS)) | np.isin(depart, list(AEROPORTS))
    miles = np.round(np.where(vers_aeroport, rng.gamma(6, 2.6, nb), rng.gamma(2.2, 1.6, nb)) + 0.3, 2)
    vitesse = np.where((heure >= 7) & (heure <= 19), rng.normal(11, 2.5, nb), rng.normal(17, 3, nb)).clip(4, 40)
    secondes = (miles / vitesse * 3600 + rng.integers(60, 300, nb)).astype("int64")
    attente = rng.integers(60, 900, nb)
    tarif = np.round(2.5 + miles * 1.9 + secondes / 60 * 0.6 + rng.normal(0, 2, nb), 2).clip(5, None)

    df = pd.DataFrame({
        "hvfhs_license_num": rng.choice(["HV0003", "HV0005"], nb, p=[0.72, 0.28]),
        "dispatching_base_num": "B03404",
        "request_datetime": prise - pd.to_timedelta(attente, unit="s"),
        "on_scene_datetime": prise - pd.to_timedelta((attente * 0.2).astype("int64"), unit="s"),
        "pickup_datetime": prise,
        "dropoff_datetime": prise + pd.to_timedelta(secondes, unit="s"),
        "PULocationID": depart.astype("int32"),
        "DOLocationID": arrivee.astype("int32"),
        "trip_miles": miles,
        "trip_time": secondes,
        "base_passenger_fare": tarif,
        "tolls": np.where(vers_aeroport & (rng.random(nb) < 0.4), 6.94, 0.0),
        "bcf": np.round(tarif * 0.025, 2),
        "sales_tax": np.round(tarif * 0.08875, 2),
        "congestion_surcharge": np.where(rng.random(nb) < 0.6, 2.75, 0.0),
        "airport_fee": np.where(vers_aeroport, 2.5, 0.0),
        "tips": np.where(rng.random(nb) < 0.2, np.round(tarif * rng.uniform(0.1, 0.25, nb), 2), 0.0),
        "driver_pay": np.round(tarif * 0.72, 2),
        "shared_request_flag": np.where(rng.random(nb) < 0.03, "Y", "N"),
        "shared_match_flag": "N",
        "wav_request_flag": np.where(rng.random(nb) < 0.01, "Y", "N"),
    })
    # anomalies à nettoyer : doublons, durées négatives, distances nulles, zones manquantes
    anomalies = rng.choice(nb, max(nb // 100, 4), replace=False)
    a, b, c, d = np.array_split(anomalies, 4)
    df.loc[a, "dropoff_datetime"] = df.loc[a, "pickup_datetime"] - pd.Timedelta(minutes=5)
    df.loc[b, "trip_miles"] = 0.0
    df.loc[c, "base_passenger_fare"] = -df.loc[c, "base_passenger_fare"]
    df["PULocationID"] = df["PULocationID"].astype("Int32")
    df.loc[d, "PULocationID"] = pd.NA
    df = pd.concat([df, df.sample(max(nb // 200, 2), random_state=graine)], ignore_index=True)
    return df.sort_values("pickup_datetime", ignore_index=True)


def generer(dossier: str | Path = "data/demo", mois: str = "2024-01", nb: int = 20000, graine: int = 2024) -> dict:
    dossier = Path(dossier)
    dossier.mkdir(parents=True, exist_ok=True)
    trajets = dossier / f"fhvhv_{mois}.parquet"
    generer_trajets(mois, nb, graine).to_parquet(trajets, index=False, row_group_size=10000,
                                                coerce_timestamps="us", allow_truncated_timestamps=True)
    return {"trajets": trajets, "zones": zones_csv(dossier / "taxi_zone_lookup.csv")}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Génère des trajets VTC de démonstration")
    parser.add_argument("--mois", default="2024-01")
    parser.add_argument("--trajets", type=int, default=20000)
    parser.add_argument("--graine", type=int, default=2024)
    parser.add_argument("--dossier", default="data/demo")
    args = parser.parse_args(argv)
    chemins = generer(args.dossier, args.mois, args.trajets, args.graine)
    print(f"{args.trajets} trajets écrits dans {chemins['trajets']} ; zones : {chemins['zones']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
