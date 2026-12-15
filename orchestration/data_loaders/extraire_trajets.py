from datetime import date

from taxinomie import pipeline
from taxinomie.config import charger_config

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def extraire(*args, **kwargs):
    """Dépose le mois brut dans le lac et transmet les paramètres du run aux blocs suivants."""
    # execution_date est fournie par le planificateur, pas par `mage run`
    jour = kwargs.get('execution_date') or date.today()
    mois = pipeline.mois_a_traiter(jour, kwargs.get('mois'))
    racine = kwargs.get('racine') or None
    demo = bool(kwargs.get('demo'))
    pipeline.etape_extraction(charger_config(), mois, racine, demo)
    return {'mois': mois, 'racine': racine, 'demo': demo}


@test
def test_parametres(run, *args) -> None:
    assert run['mois'], 'aucun mois à traiter'
