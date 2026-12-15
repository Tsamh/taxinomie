"""Rapport HTML autonome d'un mois, calculé depuis l'entrepôt (mêmes tables et vues que Power BI).

Utilisation :
    python -m taxinomie.rapport                                  # dernier mois chargé
    python -m taxinomie.rapport --mois 2024-01 --sortie rapports/2024-01.html
"""
from __future__ import annotations

import argparse
import logging
from html import escape
from pathlib import Path

from .config import Config, charger_config
from .load import LoadError, connexion

log = logging.getLogger("taxinomie")
JOURS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]
MOIS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre",
        "novembre", "décembre"]
NIVEAUX = 7
ESPACE = "\u202f"  # espace fine insécable


# --- Lecture de l'entrepôt ----------------------------------------------------------------------------

def _lignes(cur, sql: str, mois: str) -> list[dict]:
    cur.execute(sql, (mois,))
    noms = [c[0] for c in cur.description]
    return [dict(zip(noms, ligne)) for ligne in cur.fetchall()]


def lire_donnees(conn, mois: str | None = None) -> dict:
    with conn.cursor() as cur:
        if mois is None:
            cur.execute("SELECT MAX(mois) FROM agg_activite_quotidienne")
            mois = cur.fetchone()[0]
        synthese = _lignes(cur, "SELECT * FROM v_synthese_mensuelle WHERE mois = %s", mois) if mois else []
        if not synthese:
            raise LoadError(f"aucun trajet dans l'entrepôt pour {mois or 'le moindre mois'}")
        zones = "SELECT zone, arrondissement, trajets, duree_moyenne_min FROM agg_zones WHERE mois = %s"
        return {
            "mois": mois,
            "synthese": synthese[0],
            "creneaux": _lignes(cur, "SELECT * FROM v_pics_horaires WHERE mois = %s ORDER BY rang, jour_semaine, heure", mois),
            "quotidien": _lignes(cur, "SELECT * FROM agg_activite_quotidienne WHERE mois = %s ORDER BY date_trajet", mois),
            "departs": _lignes(cur, zones + " AND sens = 'depart' ORDER BY trajets DESC, zone LIMIT 10", mois),
            "arrivees": _lignes(cur, zones + " AND sens = 'arrivee' ORDER BY trajets DESC, zone LIMIT 10", mois),
            "frequents": _lignes(cur, "SELECT * FROM agg_trajets_frequents WHERE mois = %s AND rang <= 10 ORDER BY rang", mois),
            "extremes": _lignes(cur, "SELECT * FROM agg_trajets_extremes WHERE mois = %s AND rang <= 5 "
                                     "ORDER BY categorie DESC, rang", mois),
        }


# --- Mise en forme --------------------------------------------------------------------------------------

def nombre(x, decimales: int = 0) -> str:
    if x is None:
        return "n.d."
    return f"{x:,.{decimales}f}".replace(",", ESPACE).replace(".", ",")


def libelle_mois(mois: str) -> str:
    annee, m = mois.split("-")
    return f"{MOIS[int(m) - 1]} {annee}"


def _e(x) -> str:
    return escape("n.d." if x is None else str(x))


def tableau(entetes: list[str], lignes: list[list[str]], gauche: int = 1) -> str:
    """Tableau HTML ; les `gauche` premières colonnes sont du texte, les autres des nombres alignés à droite."""
    def rangee(cellules, balise):
        return "<tr>" + "".join(f"<{balise}{'' if i < gauche else ' class=n'}>{_e(c)}</{balise}>"
                                for i, c in enumerate(cellules)) + "</tr>"
    return (f"<div class=defile><table><thead>{rangee(entetes, 'th')}</thead>"
            f"<tbody>{''.join(rangee(l, 'td') for l in lignes)}</tbody></table></div>")


def _details(contenu: str) -> str:
    return f"<details><summary>Voir les données</summary>{contenu}</details>"


def carte_horaire(creneaux: list[dict], mesure: str, titre_mesure: str, famille: str, decimales: int = 0) -> str:
    """Carte de chaleur jour x heure ; l'intensité suit la mesure entre son minimum et son maximum."""
    valeurs = {(c["jour_semaine"], c["heure"]): c[mesure] for c in creneaux if c[mesure] is not None}
    mini, maxi = min(valeurs.values()), max(valeurs.values())
    etendue = (maxi - mini) or 1
    cote_x, cote_y, x0, y0 = 30, 26, 76, 6
    svg = [f'<svg viewBox="0 0 {x0 + 24 * cote_x} {y0 + 7 * cote_y + 22}" role="img" '
           f'aria-label="{_e(titre_mesure)} par jour et par heure">']
    for j, nom in enumerate(JOURS, 1):
        y = y0 + (j - 1) * cote_y
        svg.append(f'<text x="{x0 - 8}" y="{y + cote_y / 2 + 4}" text-anchor="end">{nom}</text>')
        for h in range(24):
            v = valeurs.get((j, h))
            classe = "vide" if v is None else f"{famille}{min(int((v - mini) / etendue * NIVEAUX), NIVEAUX - 1)}"
            bulle = f"{nom} {h} h - {titre_mesure} : {nombre(v, decimales)}" if v is not None else f"{nom} {h} h - aucun trajet"
            svg.append(f'<rect class="{classe}" x="{x0 + h * cote_x + 1}" y="{y + 1}" width="{cote_x - 2}" '
                       f'height="{cote_y - 2}" rx="3" data-t="{_e(bulle)}"/>')
    for h in range(0, 24, 3):
        svg.append(f'<text x="{x0 + h * cote_x + cote_x / 2}" y="{y0 + 7 * cote_y + 16}" text-anchor="middle">{h} h</text>')
    svg.append("</svg>")
    legende = (f'<p class=legende>{nombre(mini, decimales)} ' + "".join(f'<i class="{famille}{i}"></i>' for i in range(NIVEAUX))
               + f" {nombre(maxi, decimales)}</p>")
    table = tableau(["Jour"] + [f"{h} h" for h in range(24)],
                    [[nom] + [nombre(valeurs.get((j, h)), decimales) for h in range(24)] for j, nom in enumerate(JOURS, 1)])
    return "<div class=defile>" + "".join(svg) + "</div>" + legende + _details(table)


def barres(zones: list[dict]) -> str:
    """Barres horizontales étiquetées (l'étiquette tient lieu d'axe)."""
    maxi = max(z["trajets"] for z in zones)
    pas, x0, large = 28, 190, 230
    svg = [f'<svg viewBox="0 0 {x0 + large + 70} {len(zones) * pas + 4}" role="img" aria-label="Trajets par zone">']
    for i, z in enumerate(zones):
        y, l = i * pas + 4, max(z["trajets"] / maxi * large, 4)
        nom = z["zone"] or "zone inconnue"
        court = nom if len(nom) <= 27 else nom[:26] + "…"
        bulle = f'{nom} ({z["arrondissement"] or "n.d."}) - {nombre(z["trajets"])} trajets, {nombre(z["duree_moyenne_min"], 1)} min en moyenne'
        svg.append(f'<g data-t="{_e(bulle)}"><rect class=cible x="0" y="{y - 4}" width="{x0 + large + 70}" height="{pas}"/>'
                   f'<text class=fort x="{x0 - 8}" y="{y + 14}" text-anchor="end">{_e(court)}</text>'
                   f'<path class=serie d="M{x0},{y} h{l - 4:.1f} q4,0 4,4 v12 q0,4 -4,4 h-{l - 4:.1f} z"/>'
                   f'<text x="{x0 + l + 6:.1f}" y="{y + 14}">{nombre(z["trajets"])}</text></g>')
    return "".join(svg) + "</svg>"


def _graduations(maxi: float) -> list[int]:
    pas = 1
    while maxi / pas > 5:
        for facteur in (2, 5, 10):
            if maxi / (pas * facteur) <= 5:
                return list(range(0, int(maxi / (pas * facteur)) * pas * facteur + 1, pas * facteur))
        pas *= 10
    return list(range(0, int(maxi) + 1, pas))


def courbe(quotidien: list[dict]) -> str:
    """Trajets par jour, week-ends sur fond grisé."""
    maxi = max(q["trajets"] for q in quotidien) * 1.08
    x0, y0, large, haut = 60, 8, 720, 200
    pas = large / len(quotidien)

    def px(i):
        return x0 + (i + 0.5) * pas

    def py(v):
        return y0 + haut - v / maxi * haut
    svg = [f'<svg viewBox="0 0 {x0 + large + 10} {y0 + haut + 26}" role="img" aria-label="Trajets par jour">']
    svg += [f'<rect class=weekend x="{px(i) - pas / 2:.1f}" y="{y0}" width="{pas:.1f}" height="{haut}"/>'
            for i, q in enumerate(quotidien) if q["week_end"]]
    for g in _graduations(maxi):
        svg.append(f'<line class="{"axe" if g == 0 else "grille"}" x1="{x0}" x2="{x0 + large}" y1="{py(g):.1f}" y2="{py(g):.1f}"/>'
                   f'<text x="{x0 - 8}" y="{py(g) + 4:.1f}" text-anchor="end">{nombre(g)}</text>')
    points = " ".join(f"{px(i):.1f},{py(q['trajets']):.1f}" for i, q in enumerate(quotidien))
    svg.append(f'<polyline class=ligne points="{points}"/>')
    for i, q in enumerate(quotidien):
        if i % 5 == 0:
            svg.append(f'<text x="{px(i):.1f}" y="{y0 + haut + 18}" text-anchor="middle">{q["date_trajet"]:%d/%m}</text>')
        bulle = (f'{q["nom_jour"]} {q["date_trajet"]:%d/%m/%Y} - {nombre(q["trajets"])} trajets, '
                 f'{nombre(q["duree_moyenne_min"], 1)} min, {nombre(q["chiffre_affaires"])} $')
        svg.append(f'<g class=jour data-t="{_e(bulle)}"><rect class=cible x="{px(i) - pas / 2:.1f}" y="{y0}" width="{pas:.1f}" height="{haut}"/>'
                   f'<line class=repere x1="{px(i):.1f}" x2="{px(i):.1f}" y1="{y0}" y2="{y0 + haut}"/>'
                   f'<circle class=point cx="{px(i):.1f}" cy="{py(q["trajets"]):.1f}" r="4.5"/></g>')
    table = tableau(["Date", "Jour", "Trajets", "Durée moyenne (min)", "Prix moyen ($)", "Chiffre d'affaires ($)"],
                    [[f'{q["date_trajet"]:%d/%m/%Y}', q["nom_jour"], nombre(q["trajets"]), nombre(q["duree_moyenne_min"], 1),
                      nombre(q["prix_moyen"], 2), nombre(q["chiffre_affaires"])] for q in quotidien], gauche=2)
    return "<div class=defile>" + "".join(svg) + "</svg></div>" + _details(table)


def constats(d: dict) -> list[str]:
    """Phrases de synthèse calculées à partir des données."""
    pic, creux = d["creneaux"][0], d["creneaux"][-1]
    lent = max(d["creneaux"], key=lambda c: c["duree_moyenne_min"])
    paire = d["frequents"][0]
    return [
        f'Créneau le plus chargé : {pic["nom_jour"]} à {pic["heure"]} h, {nombre(pic["indice_affluence"], 1)} fois '
        f'l\'affluence moyenne d\'un créneau ; le plus calme : {creux["nom_jour"]} à {creux["heure"]} h.',
        f'Trajets les plus longs en moyenne : {lent["nom_jour"]} à {lent["heure"]} h ({nombre(lent["duree_moyenne_min"], 1)} min).',
        f'Liaison la plus fréquente : {paire["zone_depart"] or "zone inconnue"} vers {paire["zone_arrivee"] or "zone inconnue"} '
        f'({nombre(paire["trajets"])} trajets).',
    ]


STYLE = """
:root{color-scheme:light;--page:#f9f9f9;--surface:#fff;--encre:#191919;--encre2:#666;--grille:#e7e7e7;--axe:#c2c2c2;
--bord:rgba(11,11,11,.1);--serie:#257de0;--we:#f2f2f2;
--a0:#cce3fd;--a1:#9dc8f7;--a2:#6aabf1;--a3:#338ced;--a4:#2370cd;--a5:#1757ac;--a6:#0e3d7e;
--b0:#fde0d0;--b1:#fbc3a5;--b2:#f8a177;--b3:#f47230;--b4:#cf581b;--b5:#a14213;--b6:#742e0c}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--page:#0b0b0b;--surface:#191919;--encre:#efefef;--encre2:#9c9c9c;
--grille:#303030;--axe:#474747;--bord:rgba(255,255,255,.1);--serie:#338ced;--we:#232323;
--a0:#0e3d7e;--a1:#1757ac;--a2:#2370cd;--a3:#338ced;--a4:#6aabf1;--a5:#9dc8f7;--a6:#cce3fd;
--b0:#742e0c;--b1:#a14213;--b2:#cf581b;--b3:#f47230;--b4:#f8a177;--b5:#fbc3a5;--b6:#fde0d0}}
*{box-sizing:border-box}body{margin:0;background:var(--page);color:var(--encre);font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
main{max-width:1080px;margin:auto;padding:32px 20px 48px}h1{font-size:28px;margin:0}h2{font-size:17px;margin:0 0 2px}
.sous{color:var(--encre2);margin:0 0 14px}header .sous{margin-bottom:20px}
section,.tuile{background:var(--surface);border:1px solid var(--bord);border-radius:10px;padding:18px 20px;min-width:0}
section{margin-top:16px}.tuiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px}
.tuile b{display:block;font-size:24px;font-weight:600}.tuile span{color:var(--encre2);font-size:13px}
.duo{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(420px,100%),1fr));gap:16px}
svg{display:block;width:100%;height:auto}svg text{font-size:12px;fill:var(--encre2);font-variant-numeric:tabular-nums}svg text.fort{fill:var(--encre)}
.serie{fill:var(--serie)}.ligne{fill:none;stroke:var(--serie);stroke-width:2;stroke-linejoin:round}.grille{stroke:var(--grille)}.axe{stroke:var(--axe)}
.weekend{fill:var(--we)}.cible{fill:transparent}.vide{fill:none;stroke:var(--grille)}.repere{stroke:var(--axe);opacity:0}
.point{fill:var(--serie);stroke:var(--surface);stroke-width:2;opacity:0}.jour:hover .repere,.jour:hover .point{opacity:1}
g[data-t]:hover .serie{opacity:.8}rect[data-t]:hover{stroke:var(--encre);stroke-width:1.5}
.legende{display:flex;align-items:center;gap:2px;font-size:12px;color:var(--encre2);margin:10px 0 0}.legende i{width:22px;height:10px;border-radius:2px}
.legende i:first-of-type{margin-left:6px}.legende i:last-of-type{margin-right:6px}
.defile{overflow-x:auto}.defile svg{min-width:620px}table{border-collapse:collapse;width:100%;font-size:13.5px}
th,td{text-align:left;padding:6px 10px;border-bottom:1px solid var(--grille);white-space:nowrap}th{color:var(--encre2);font-weight:500}
.n{text-align:right;font-variant-numeric:tabular-nums}details{margin-top:12px}summary{cursor:pointer;color:var(--encre2);font-size:13px}
ul{margin:0;padding-left:18px}footer{color:var(--encre2);font-size:13px;margin-top:20px}
#bulle{position:fixed;pointer-events:none;background:var(--encre);color:var(--surface);padding:5px 9px;border-radius:6px;font-size:13px;opacity:0;max-width:280px}
""" + "".join(f".{f}{i}{{fill:var(--{f}{i});background:var(--{f}{i})}}" for f in "ab" for i in range(NIVEAUX))

SCRIPT = """
const b=document.getElementById('bulle');
document.addEventListener('pointermove',e=>{const c=e.target.closest('[data-t]');if(!c){b.style.opacity=0;return}
b.textContent=c.dataset.t;b.style.opacity=1;
b.style.left=Math.max(8,Math.min(e.clientX+14,innerWidth-b.offsetWidth-8))+'px';
b.style.top=(e.clientY+b.offsetHeight+24>innerHeight?e.clientY-b.offsetHeight-12:e.clientY+16)+'px'});
"""


def construire(d: dict, note: str = "") -> str:
    s, titre = d["synthese"], f"Trajets Uber à New York - {libelle_mois(d['mois'])}"
    tuiles = [(nombre(s["trajets"]), "trajets"), (nombre(s["duree_moyenne_min"], 1) + " min", "durée moyenne"),
              (nombre(s["attente_moyenne_min"], 1) + " min", "attente moyenne"),
              (nombre(s["prix_moyen"], 2) + " $", "prix moyen"),
              (nombre(100 * s["part_aeroport"], 1) + " %", "trajets aéroport"),
              (nombre(100 * s["part_avec_pourboire"], 1) + " %", "trajets avec pourboire")]
    frequents = tableau(["Départ", "Arrivée", "Trajets", "Durée moyenne (min)", "Prix moyen ($)"],
                        [[f["zone_depart"], f["zone_arrivee"], nombre(f["trajets"]), nombre(f["duree_moyenne_min"], 1),
                          nombre(f["prix_moyen"], 2)] for f in d["frequents"]], gauche=2)
    extremes = tableau(["Catégorie", "Départ", "Arrivée", "Prise en charge", "Distance (miles)", "Durée (min)", "Prix ($)"],
                       [[x["categorie"], x["zone_depart"], x["zone_arrivee"], f'{x["prise_en_charge_le"]:%d/%m %H:%M}',
                         nombre(x["distance_miles"], 2), nombre(x["duree_min"], 1), nombre(x["prix_total"], 2)]
                        for x in d["extremes"]], gauche=4)
    return f"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{_e(titre)}</title><style>{STYLE}</style></head><body><main>
<header><h1>{_e(titre)}</h1><p class=sous>{_e(note or "Source : TLC Trip Record Data, trajets nettoyés.")}</p></header>
<div class=tuiles>{"".join(f"<div class=tuile><b>{_e(v)}</b><span>{_e(l)}</span></div>" for v, l in tuiles)}</div>
<section><h2>À retenir</h2><ul>{"".join(f"<li>{_e(c)}</li>" for c in constats(d))}</ul></section>
<section><h2>Activité par jour et par heure</h2><p class=sous>Nombre de trajets pris en charge sur le mois</p>
{carte_horaire(d["creneaux"], "trajets", "trajets", "a")}</section>
<section><h2>Temps de trajet par jour et par heure</h2><p class=sous>Durée moyenne en minutes</p>
{carte_horaire(d["creneaux"], "duree_moyenne_min", "durée moyenne (min)", "b", 1)}</section>
<section><h2>Trajets par jour</h2><p class=sous>Week-ends sur fond grisé</p>{courbe(d["quotidien"])}</section>
<div class=duo><section><h2>Zones de départ</h2><p class=sous>Les 10 plus fréquentées, en trajets</p>{barres(d["departs"])}</section>
<section><h2>Zones d'arrivée</h2><p class=sous>Les 10 plus fréquentées, en trajets</p>{barres(d["arrivees"])}</section></div>
<section><h2>Liaisons les plus fréquentes</h2>{frequents}</section>
<section><h2>Trajets les plus courts et les plus longs</h2>{extremes}</section>
<footer>Rapport généré par taxinomie à partir de l'entrepôt.</footer>
</main><div id=bulle role=status></div><script>{SCRIPT}</script></body></html>
"""


def generer(cfg: Config, mois: str | None = None, sortie: str | Path | None = None, note: str = "") -> Path:
    with connexion(cfg) as conn:
        donnees = lire_donnees(conn, mois)
    chemin = Path(sortie) if sortie else Path("rapports") / f"trajets-{donnees['mois']}.html"
    chemin.parent.mkdir(parents=True, exist_ok=True)
    chemin.write_text(construire(donnees, note), encoding="utf-8")
    log.info("rapport écrit : %s", chemin)
    return chemin


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Rapport HTML d'un mois de trajets")
    parser.add_argument("--mois", help="mois AAAA-MM (défaut : le dernier chargé)")
    parser.add_argument("--sortie", help="fichier HTML à écrire")
    parser.add_argument("--note", default="", help="mention affichée sous le titre à la place de la source (ex. : données simulées)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    try:
        generer(charger_config(), args.mois, args.sortie, args.note)
    except LoadError as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
