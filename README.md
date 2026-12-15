# taxinomie

> **Taxi + taxinomie** : classer, ranger et décrire des millions de trajets VTC. Ce pipeline ETL
> transforme les trajets Uber publiés par la Taxi & Limousine Commission (TLC) de New York en
> indicateurs sur les temps de trajet, les zones les plus fréquentées et les pics d'activité.

Exemple de résultat : [rapport HTML généré sur des données simulées](docs/apercu-rapport.html)
(à télécharger puis à ouvrir dans un navigateur).

## Contexte

Une plateforme de VTC veut comprendre ses trajets pour ajuster ses tarifs, anticiper les pics
d'activité et améliorer l'expérience client. La source est le
[TLC Trip Record Dataset](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) : chaque mois,
la TLC publie tous les trajets des grandes plateformes (fichiers *High Volume FHV*, licence `HV0003`
pour Uber), avec horaires, zones de départ et d'arrivée, distance, durée et détail du prix.

Le pipeline répond à quatre questions :

- combien de temps dure un trajet selon l'heure et le jour de la semaine ?
- quelles zones concentrent les départs et les arrivées ?
- quand ont lieu les pics, et comment l'activité évolue-t-elle au fil du mois ?
- quels sont les trajets les plus courts et les plus longs ?

## Architecture

```mermaid
flowchart LR
    TLC[Fichiers TLC<br/>Parquet mensuels] --> E
    subgraph Mage [Pipeline Mage mensuel]
        E[extraire_trajets<br/>requests - pyarrow] --> T[transformer_trajets<br/>PySpark]
        T --> L[charger_entrepot<br/>transactionnel]
        L --> R[publier_rapport<br/>HTML]
    end
    E --> B[(S3 / MinIO<br/>brut)]
    B --> T
    T --> P[(S3 / MinIO<br/>propre - agrégats)]
    P --> L
    L --> W[(Redshift / PostgreSQL)]
    W --> R
    W --> BI[Power BI]
```

## Technologies

| Étape | Choix | Pourquoi |
|---|---|---|
| Extraction | Python - **requests** - pyarrow | téléchargement en flux, filtrage Uber groupe de lignes par groupe de lignes (mémoire bornée) |
| Lac de données | **AWS S3** (MinIO en local) | partitions par mois ; MinIO offre la même API sans compte AWS |
| Transformation | **PySpark** | nettoyage et agrégations sur des millions de lignes par mois |
| Entrepôt | **Amazon Redshift** (PostgreSQL 16 en local) | même SQL pour les deux ; tri et distribution activés sur Redshift |
| Orchestration | **Mage** | un bloc par étape, tests de données entre les blocs, reprises et planification mensuelle |
| Visualisation | **Power BI** + rapport HTML généré | exploration des agrégats ; rapport autonome à chaque run |
| Conteneurisation | Docker Compose | MinIO, PostgreSQL et Mage en une commande |

## Démarrage rapide

### Sans Docker, avec des trajets simulés

Il faut Python 3.10 à 3.12, Java 17 et un PostgreSQL accessible.

```bash
pip install -r requirements.txt
cp .env.example .env                    # renseigner ENTREPOT_URL
python -m taxinomie.pipeline --demo     # rapport dans rapports/trajets-2024-01.html
```

### Pile complète

```bash
cp .env.example .env                    # choisir les mots de passe
docker compose up -d --build
```

| Service | Adresse |
|---|---|
| Mage | http://localhost:6789 (identifiant `admin@admin.com`, mot de passe `MAGE_ADMIN_PASSWORD` du fichier `.env`) |
| Console MinIO | http://localhost:9001 |
| PostgreSQL | `localhost:5432`, base `taxinomie` |

Lancer un mois à la main :

```bash
# trajets simulés
docker compose exec mage mage run orchestration trajets_mensuels --runtime-vars '{"demo": true, "mois": "2024-01"}'
# données réelles de la TLC (plusieurs centaines de Mo par mois)
docker compose exec mage mage run orchestration trajets_mensuels --runtime-vars '{"mois": "2024-01"}'
```

Le déclencheur `mensuel` s'exécute le 5 de chaque mois et traite le mois publié deux mois plus tôt,
délai habituel de publication de la TLC. Les étapes se lancent aussi une par une :
`python -m taxinomie.extract`, `transform`, `load` et `rapport`.

## Qualité des données

Chaque ligne rejetée est comptée une seule fois, sous la première règle enfreinte :

| Règle | Rejet |
|---|---|
| doublons | lignes strictement identiques |
| zones | départ ou arrivée manquant |
| durée | nulle, négative ou supérieure à 6 heures |
| distance | nulle, ou vitesse moyenne supérieure à 80 mph |
| tarif | négatif |
| période | prise en charge hors du mois traité |

D'autres contrôles encadrent le chargement :

- Mage arrête le run si plus de 10 % des trajets sont rejetés ;
- le nombre de lignes chargées doit égaler celui des fichiers Parquet ;
- la somme des agrégats doit égaler le nombre de trajets détaillés ;
- tout un mois est remplacé dans une seule transaction : une relance ne crée pas de doublons, un échec
  laisse la version précédente intacte.

## Modèle de l'entrepôt

| Objet | Rôle |
|---|---|
| `fait_trajets` | un trajet nettoyé et enrichi par ligne |
| `dim_zone` | zones de taxi de New York |
| `agg_activite_horaire` | indicateurs par jour de la semaine et par heure |
| `agg_activite_quotidienne` | indicateurs par date |
| `agg_zones` | indicateurs par zone, au départ et à l'arrivée |
| `agg_trajets_frequents` | les 100 liaisons les plus fréquentes |
| `agg_trajets_extremes` | les 20 trajets les plus courts et les 20 plus longs |
| `journal_chargements` | historique des chargements |
| `v_synthese_mensuelle`, `v_pics_horaires`, `v_zones_bilan` | vues pour le tableau de bord |

Le montage du tableau de bord (connexion, mesures DAX, pages) est décrit dans
[docs/power-bi.md](docs/power-bi.md).

## Passer sur AWS

Laisser `S3_ENDPOINT` vide, pointer `ENTREPOT_URL` vers le cluster Redshift et renseigner
`REDSHIFT_IAM_ROLE` : le chargement utilise alors un `COPY` direct des fichiers Parquet depuis S3. Cette
variante est couverte par des tests unitaires sur les commandes générées, pas encore par un essai sur un
cluster réel.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

La suite lance un vrai Spark local et un PostgreSQL embarqué, et simule S3 avec moto : aucun service
externe n'est nécessaire.

## Organisation

```
taxinomie/        extract, transform, load, rapport, pipeline, demo
orchestration/    projet Mage : blocs, pipeline et déclencheur
sql/              schéma et vues de l'entrepôt
config/           mois, licence et adresses des sources
docs/             aperçu du rapport et guide Power BI
tests/
```
