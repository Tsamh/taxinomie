# Tableau de bord Power BI

Power BI Desktop lit directement les tables d'agrégats et les vues de l'entrepôt : aucun calcul lourd
n'est fait dans le rapport, même avec plusieurs millions de trajets par mois.

## Connexion

1. **Obtenir les données** puis **Base de données PostgreSQL** (ou **Amazon Redshift** en production).
2. Serveur `localhost:5432`, base `taxinomie`, mode **Importer**. Identifiants : ceux du fichier `.env`.
3. Sélectionner les tables et vues suivantes du schéma `public` :

| Objet | Contenu |
|---|---|
| `v_synthese_mensuelle` | une ligne par mois : volumes, durées, prix, parts aéroport et pourboire |
| `v_pics_horaires` | une ligne par créneau (jour x heure) avec son rang et son indice d'affluence |
| `v_zones_bilan` | départs, arrivées et solde de chaque zone |
| `agg_zones` | indicateurs par zone, selon le sens (départ ou arrivée) |
| `agg_activite_quotidienne` | indicateurs par jour |
| `agg_trajets_frequents` | les 100 liaisons les plus fréquentes du mois |
| `agg_trajets_extremes` | les trajets les plus courts et les plus longs |

`fait_trajets` (une ligne par trajet) est à réserver au mode **DirectQuery**, pour l'exploration fine.

## Modèle

Créer une table `Mois` qui filtre toutes les autres (relation un à plusieurs sur la colonne `mois`) :

```dax
Mois = DISTINCT(v_synthese_mensuelle[mois])
```

Trier `nom_jour` par `jour_semaine` (**Outils de colonne** puis **Trier par colonne**), sinon les jours
s'affichent par ordre alphabétique.

## Mesures

Une moyenne de moyennes serait fausse : les durées sont pondérées par le nombre de trajets.

```dax
Trajets = SUM(agg_activite_quotidienne[trajets])

Durée moyenne =
DIVIDE(
    SUMX(agg_activite_quotidienne, agg_activite_quotidienne[trajets] * agg_activite_quotidienne[duree_moyenne_min]),
    [Trajets]
)

Chiffre d'affaires = SUM(agg_activite_quotidienne[chiffre_affaires])

Part du week-end =
DIVIDE(CALCULATE([Trajets], agg_activite_quotidienne[week_end] = TRUE()), [Trajets])

Trajets du créneau = SUM(v_pics_horaires[trajets])

Durée moyenne du créneau =
DIVIDE(SUMX(v_pics_horaires, v_pics_horaires[trajets] * v_pics_horaires[duree_moyenne_min]), [Trajets du créneau])
```

## Pages conseillées

| Page | Visuels |
|---|---|
| **Vue d'ensemble** | segment `Mois` - cartes Trajets, Durée moyenne, Chiffre d'affaires - courbe des trajets par jour |
| **Pics horaires** | matrice `nom_jour` x `heure` colorée par Trajets du créneau, la même par Durée moyenne du créneau |
| **Zones** | barres des 10 premières zones de `agg_zones`, segment `sens` - tableau du solde par zone (`v_zones_bilan`) |
| **Liaisons et extrêmes** | tableaux `agg_trajets_frequents` et `agg_trajets_extremes` |

Le rapport HTML produit à chaque run (`python -m taxinomie.rapport`) reprend ces visuels et sert de
référence pour vérifier les chiffres affichés.
