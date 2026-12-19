#!/usr/bin/env bash
# Preuve pour le rapport : arborescence du lac (Bronze / Silver / Gold).
# "mcli" est le client mc de MinIO tel qu'embarque dans l'image pgsty/silo.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p rapport/captures
docker compose exec -T minio mcli alias set local http://localhost:9000 minioadmin minioadmin123 > /dev/null
docker compose exec -T minio mcli ls --recursive local/lake/ | tee rapport/captures/mc_ls_recursive_lake.txt | \
  awk '{print $NF}' | cut -d/ -f1-2 | sort | uniq -c
echo "Liste complete : rapport/captures/mc_ls_recursive_lake.txt"
# Equivalent avec le client AWS :  docker compose run --rm aws s3 ls --recursive s3://lake/
