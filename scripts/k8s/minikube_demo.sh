#!/usr/bin/env bash
# Single-command bounded Kubernetes (Minikube) fixture run, acceptance, and teardown.
set -euo pipefail

PROFILE="${K8S_MINIKUBE_PROFILE:-it4931-k8s-verify}"
MODE="${K8S_MODE:-fixture}"
RUN_ID="${K8S_RUN_ID:-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')}"
COMMIT_SHA="$(git rev-parse HEAD)"
OUT_DIR="/tmp/it4931-k8s-${RUN_ID}"

if ! minikube -p "$PROFILE" status >/dev/null 2>&1; then
  minikube start -p "$PROFILE" --driver=docker --cpus=4 --memory=11264 --disk-size=16g --wait=all
fi

docker build --target k8s-runner --build-arg MODULE4_COMMIT="$COMMIT_SHA" -t instacart-module4d-k8s-api:b1 .
docker build --target pipeline --build-arg MODULE4_COMMIT="$COMMIT_SHA" -t "instacart-pipeline-k8s:${RUN_ID}" .

for img in \
  "instacart-module4d-k8s-api:b1" \
  "instacart-pipeline-k8s:${RUN_ID}" \
  "mongo:7.0.16" \
  "apache/kafka:3.7.0" \
  "bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8" \
  "bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8"; do
  docker save "$img" | docker exec -i "$PROFILE" ctr -n k8s.io images import - >/dev/null
done

rm -rf "$OUT_DIR"
export IT4931_CAPACITY_RESERVE_FREE_DISK_GIB="${IT4931_CAPACITY_RESERVE_FREE_DISK_GIB:-2.0}"

python3 -m scripts.k8s.orchestrator run \
  --run-id "$RUN_ID" \
  --context "$PROFILE" \
  --mode "$MODE" \
  --output "$OUT_DIR" \
  --execute

kubectl --context "$PROFILE" -n "it4931-k8s-${RUN_ID}" get pods,jobs,pvc,netpol,svc -o wide

python3 -m scripts.k8s.orchestrator acceptance \
  --run-id "$RUN_ID" \
  --context "$PROFILE" \
  --mode "$MODE" \
  --pipeline-dir "${OUT_DIR}/pipeline" \
  --execute

python3 -m scripts.k8s.orchestrator teardown \
  --run-id "$RUN_ID" \
  --context "$PROFILE" \
  --execute
