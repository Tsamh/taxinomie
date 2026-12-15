"""Rapport HTML : mise en forme et contenu, à partir de données construites à la main."""
from datetime import date, datetime

from taxinomie import rapport


def _donnees():
    creneaux = [dict(jour_semaine=1, nom_jour="lundi", heure=18, trajets=300, duree_moyenne_min=30.0, indice_affluence=1.5),
                dict(jour_semaine=6, nom_jour="samedi", heure=3, trajets=100, duree_moyenne_min=45.5, indice_affluence=0.5)]
    zone = dict(zone="<JFK> & Cie", arrondissement=None, trajets=250, duree_moyenne_min=40.0)
    jour = dict(nom_jour="lundi", week_end=False, duree_moyenne_min=33.0, prix_moyen=20.0, chiffre_affaires=8000.0)
    return {
        "mois": "2024-01", "creneaux": creneaux, "departs": [zone], "arrivees": [dict(zone, zone=None)],
        "synthese": dict(trajets=12345, duree_moyenne_min=33.25, attente_moyenne_min=None, prix_moyen=20.0,
                         part_aeroport=0.4, part_avec_pourboire=0.2),
        "quotidien": [dict(jour, date_trajet=date(2024, 1, 1), trajets=200),
                      dict(jour, date_trajet=date(2024, 1, 6), trajets=200, nom_jour="samedi", week_end=True)],
        "frequents": [dict(zone_depart="A", zone_arrivee="B", trajets=50, duree_moyenne_min=10.0, prix_moyen=15.0)],
        "extremes": [dict(categorie="plus long", zone_depart="A", zone_arrivee=None, distance_miles=40.0, duree_min=90.0,
                          prise_en_charge_le=datetime(2024, 1, 3, 8, 5), prix_total=150.0)],
    }


def test_format_des_nombres():
    assert rapport.nombre(1234567.891, 2) == "1 234 567,89"
    assert rapport.nombre(None) == "n.d."
    assert rapport.libelle_mois("2024-08") == "août 2024"


def test_graduations_rondes():
    assert rapport._graduations(725) == [0, 200, 400, 600]
    assert rapport._graduations(4) == [0, 1, 2, 3, 4]
    assert 2 <= len(rapport._graduations(612_345)) <= 6


def test_constats():
    charge, longs, liaison = rapport.constats(_donnees())
    assert "lundi à 18 h, 1,5 fois" in charge and "samedi à 3 h" in charge
    assert "samedi à 3 h (45,5 min)" in longs and "A vers B (50 trajets)" in liaison


def test_html_echappe_et_complet():
    html = rapport.construire(_donnees(), note="Données simulées")
    assert "&lt;JFK&gt; &amp; Cie" in html and "<JFK>" not in html
    assert "janvier 2024" in html and "Données simulées" in html
    assert html.count('class="vide"') == 2 * (7 * 24 - 2)     # créneaux sans trajet, sur les deux cartes
    assert html.count("class=weekend") == 1
    assert "None" not in html


def test_une_seule_valeur():
    """Toutes les cellules égales : pas de division par zéro."""
    d = _donnees()
    d["creneaux"] = d["creneaux"][:1]
    assert "<svg" in rapport.construire(d)
