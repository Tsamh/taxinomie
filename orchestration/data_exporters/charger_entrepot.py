from taxinomie import pipeline
from taxinomie.config import charger_config

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_exporter
def charger(run, *args, **kwargs):
    """Remplace le mois dans l'entrepôt, dans une seule transaction."""
    return {**run, 'lignes': pipeline.etape_chargement(charger_config(), run['mois'], run['racine'])}


@test
def test_tous_les_trajets_charges(run, *args) -> None:
    assert run['lignes']['fait_trajets'] == run['nettoyage']['conservees']
