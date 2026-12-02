#!/usr/bin/env bash
# Submit the ingest job to the compose Flink cluster after `docker compose run --rm hdfs-load`.
set -euo pipefail
docker compose exec flink-jobmanager flink run -py /opt/aasld/aasld_rag/ingest/flink_job.py \
  --input hdfs://namenode:8020/aasld/cleaned --parallelism "${PARALLELISM:-2}"
# the graph needs a global view of all chunks, so it is built once the stream job finishes
docker compose run --rm api aasld build-graph
