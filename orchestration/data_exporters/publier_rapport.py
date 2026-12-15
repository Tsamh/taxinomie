from taxinomie import pipeline, rapport
from taxinomie.config import charger_config

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def publier(run, *args, **kwargs):
    """Écrit le rapport HTML du mois dans le dossier rapports/."""
    chemin = rapport.generer(charger_config(), run['mois'], note=pipeline.NOTE_DEMO if run['demo'] else '')
    return str(chemin)
