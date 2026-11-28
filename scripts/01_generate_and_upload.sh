#!/usr/bin/env bash
# Partie 2 : generation de l'historique (50 000 evenements) avec le producer.py fourni, puis copie dans lake/bronze/.
set -euo pipefail
cd "$(dirname "$0")/.."
N="${1:-50000}"
docker compose exec jupyter python3 producer/producer.py --mode file --n "$N" --output data/transactions_history.jsonl
docker compose run --rm aws s3 cp /data/transactions_history.jsonl s3://lake/bronze/history/transactions_history.jsonl
docker compose run --rm aws s3 cp /data/merchants.json s3://lake/bronze/referentiel/merchants.json
docker compose run --rm aws s3 ls --recursive s3://lake/bronze/
