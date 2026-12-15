import os

import boto3
import pytest
from moto import mock_aws

from taxinomie.config import Config
from taxinomie.stockage import StockageS3


@pytest.fixture
def cfg(tmp_path):
    return Config(dossier_donnees=tmp_path / "data", s3_bucket="test-taxinomie", s3_region="eu-west-3")


@pytest.fixture
def stockage(cfg, monkeypatch):
    for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SECURITY_TOKEN", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(k, "test")
    with mock_aws():
        s = StockageS3(cfg, client=boto3.client("s3", region_name=cfg.s3_region))
        s.preparer()
        yield s


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    from taxinomie.transform import session_spark

    s = session_spark()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
