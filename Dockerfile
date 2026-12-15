# Mage + Java (requis par PySpark) + code du pipeline
FROM python:3.10-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless git curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 1000 taxi \
    && mkdir -p /app/data /app/rapports /home/taxi/.mage_data \
    && chown -R taxi:taxi /app /home/taxi

WORKDIR /app
COPY requirements.txt requirements-mage.txt ./
RUN pip install --no-cache-dir -r requirements-mage.txt

COPY --chown=taxi:taxi config ./config
COPY --chown=taxi:taxi sql ./sql
COPY --chown=taxi:taxi taxinomie ./taxinomie
COPY --chown=taxi:taxi orchestration ./orchestration

USER taxi
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1 MAGE_DATA_DIR=/home/taxi/.mage_data
# Connecteur S3 de Spark téléchargé à la construction : les runs ne dépendent plus de Maven
RUN python -c "from taxinomie.transform import session_spark; session_spark(s3=True).stop()"

EXPOSE 6789
CMD ["mage", "start", "orchestration", "--host", "0.0.0.0", "--port", "6789"]
