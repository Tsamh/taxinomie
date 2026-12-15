"""Accès au stockage objet : AWS S3, ou MinIO en local (même API, adresse différente)."""
from __future__ import annotations

import logging
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from .config import Config

log = logging.getLogger("taxinomie")


class StockageS3:
    def __init__(self, cfg: Config, client=None):
        self.bucket = cfg.s3_bucket
        self.client = client or boto3.client("s3", endpoint_url=cfg.s3_endpoint, region_name=cfg.s3_region)

    def preparer(self) -> None:
        """Crée le bucket s'il n'existe pas encore."""
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError:
            region = self.client.meta.region_name
            options = {} if region in (None, "us-east-1") else {
                "CreateBucketConfiguration": {"LocationConstraint": region}}
            self.client.create_bucket(Bucket=self.bucket, **options)
            log.info("bucket %s créé", self.bucket)

    def existe(self, cle: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=cle)
            return True
        except ClientError:
            return False

    def deposer(self, fichier: str | Path, cle: str) -> str:
        self.client.upload_file(str(fichier), self.bucket, cle)
        log.info("déposé : s3://%s/%s", self.bucket, cle)
        return f"s3://{self.bucket}/{cle}"

    def rapatrier(self, cle: str, destination: str | Path) -> Path:
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        self.client.download_file(self.bucket, cle, str(destination))
        return destination

    def lister(self, prefixe: str = "") -> list[str]:
        cles = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefixe):
            cles += [o["Key"] for o in page.get("Contents", [])]
        return sorted(cles)
