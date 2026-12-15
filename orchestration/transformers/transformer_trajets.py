from taxinomie import pipeline
from taxinomie.config import charger_config

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

TAUX_REJET_MAX = 0.10


@transformer
def transformer_mois(run, *args, **kwargs):
    """Nettoyage, enrichissement et agrégats PySpark."""
    return {**run, 'nettoyage': pipeline.etape_transformation(charger_config(), run['mois'], run['racine'])}


@test
def test_taux_de_rejet(run, *args) -> None:
    n = run['nettoyage']
    assert n['conservees'] > 0, 'aucun trajet conservé'
    taux = 1 - n['conservees'] / n['lues']
    assert taux <= TAUX_REJET_MAX, f'{taux:.1%} des trajets rejetés : source à vérifier'
