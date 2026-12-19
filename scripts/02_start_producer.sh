#!/usr/bin/env bash
# Parties 4-5 : producteur temps reel fourni (20 evenements/s) vers Kafka. Ctrl+C pour arreter.
# Les ~5 % d'evenements en retard (jusqu'a 15 min) et ~2 % de doublons sont generes par le producteur.
set -euo pipefail
cd "$(dirname "$0")/.."
RATE="${RATE:-20}"
docker compose exec jupyter python3 producer/producer.py --mode kafka --rate "$RATE" --bootstrap kafka:9092 "$@" \
  2>&1 | tee -a logs/producer.log
