# taxinomie

> **Taxi + taxinomie** : classer, ranger et décrire des millions de trajets VTC. Ce projet est un
> pipeline ETL qui transforme les trajets Uber publiés par la Taxi & Limousine Commission (TLC) de
> New York en indicateurs sur les temps de trajet, les zones les plus fréquentées et les pics d'activité.

> Projet en cours de construction : extraction et transformation PySpark en place.

## Contexte

Une plateforme de VTC veut comprendre ses trajets pour ajuster ses tarifs, anticiper les pics
d'activité et améliorer l'expérience client. La source est le
[TLC Trip Record Dataset](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) : chaque mois,
la TLC publie tous les trajets des grandes plateformes (fichiers *High Volume FHV*, licence `HV0003` pour Uber),
avec horaires, zones de départ et d'arrivée, distance, durée et détail du prix.

## Technologies

| Étape | Choix | Pourquoi |
|---|---|---|
| Extraction | Python - **requests** - pyarrow | téléchargement en flux des fichiers mensuels, filtrage Uber groupe par groupe (mémoire bornée) |
| Stockage brut | **AWS S3** (MinIO en local) | lac de données partitionné par mois ; MinIO offre la même API S3 sans compte AWS |
| Transformation | **PySpark** | nettoyage et agrégations sur des dizaines de millions de lignes par mois |
| Entrepôt | **Amazon Redshift** (PostgreSQL en local) | entrepôt colonnes compatible SQL PostgreSQL |
| Orchestration | **Mage** | pipelines visuels en blocs (chargement, transformation, export) planifiés |
| Visualisation | **Power BI** | tableau de bord connecté à l'entrepôt |

## Avancement

- [x] Configuration (YAML surchargé par `.env`)
- [x] Extraction : téléchargement, filtrage Uber, dépôt partitionné dans S3/MinIO, mois déjà présents ignorés
- [x] Jeu de démonstration hors ligne (trajets simulés au format TLC, avec anomalies à nettoyer)
- [x] Transformation PySpark : nettoyage (doublons, zones manquantes, durées et distances incohérentes,
      tarifs négatifs, dates hors période, chaque rejet compté), enrichissement (durée, vitesse, attente,
      calendrier, prix total, pourboire, noms des zones) et agrégats (activité par heure et jour, zones,
      trajets les plus fréquents, activité quotidienne, trajets extrêmes)
- [ ] Chargement dans l'entrepôt
- [ ] Orchestration Mage, Docker Compose et tableau de bord

## Essai rapide

```bash
pip install -r requirements-dev.txt
python -m taxinomie.demo                                  # trajets simulés dans data/demo
python -m taxinomie.transform --mois 2024-01 --racine data/lac   # lac local, sans S3
pytest
```
