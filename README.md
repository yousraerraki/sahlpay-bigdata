# SahlPay.ma : plateforme Big Data pour un portefeuille mobile – Jalon 1

Projet « Écosystème Big Data 2 » (5ème année EMSI, 2026-2027). Ce livrable couvre le **Jalon 1 (Parties 1 à 3)** : cluster Kafka (KRaft) + Spark standalone + MinIO, traitement batch avec SparkCore (RDD), puis Spark SQL et DataFrames avec écriture de la couche Silver en Parquet partitionné.

## 1. Versions utilisées

| Composant | Version |
|---|---|
| Apache Spark | 3.5.3 (standalone : 1 Master et 2 Workers), Scala 2.12.18, Java 17, Python 3.10 |
| Apache Kafka | 3.8.0, mode KRaft (sans ZooKeeper) |
| MinIO (S3) | pgsty/silo:RELEASE.2026-09-16T00-00-00Z, accès Spark via hadoop-aws 3.3.4 |
| Client S3 | amazon/aws-cli |

## 2. Arborescence

    docker-compose.yml          Kafka, MinIO, Spark master + 2 workers, Jupyter
    docker/spark/               Dockerfile, spark-defaults.conf, log4j2
    producer/                   producer.py et merchants.json fournis par l'enseignante
    data/merchants.json         référentiel copié dans lake/bronze/referentiel/
    jobs/sahlpay_common.py      session Spark, chemins du lac, schémas explicites
    notebooks/                  01 cluster | 02 SparkCore (RDD) | 03 Spark SQL et DataFrames
    scripts/                    00_init.sh, 01_generate_and_upload.sh
    rapport/                    Rapport_Jalon1_SahlPay_Erraki_Bennani.pdf

## 3. Lancement (PowerShell)

    docker compose build
    docker compose up -d
    docker compose exec jupyter python3 producer/producer.py --mode file --n 50000 --output data/transactions_history.jsonl
    docker compose run --rm aws s3 cp /data/transactions_history.jsonl s3://lake/bronze/history/transactions_history.jsonl
    docker compose run --rm aws s3 cp /data/merchants.json s3://lake/bronze/referentiel/merchants.json

- Spark Master UI : http://localhost:8090 (2 Workers ALIVE)
- MinIO : http://localhost:9001 (minioadmin / minioadmin123)
- Jupyter : http://localhost:8888, puis exécuter les notebooks 01, 02 et 03 dans l'ordre
- Spark UI : http://localhost:4040

Avant d'ouvrir un nouveau notebook, arrêter le kernel du précédent (Kernel → Shut Down Kernel).

Projet réalisé en binôme : Yousra Erraki – Rania Bennani, sous l'encadrement de Pr. Meryem Ennakri.
