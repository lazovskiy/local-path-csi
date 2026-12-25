#!/usr/bin/env bash
# Checks the alerts of the chart with promtool. First it checks that the rule file is valid.
# Then it runs the tests of e2e/alerts_test.yaml, which check that the alerts fire when they
# should.
#
# Env: PROMETHEUS_IMAGE.
set -Eeuo pipefail

cd "$(dirname "$0")/.."
IMAGE="${PROMETHEUS_IMAGE:-docker.io/prom/prometheus:v3.16.0}"

docker run --rm --entrypoint promtool \
  -v "$PWD/chart/files/alerts.yaml:/rules/alerts.yaml:ro" -v "$PWD/e2e/alerts_test.yaml:/tests/alerts_test.yaml:ro" \
  "$IMAGE" check rules /rules/alerts.yaml
docker run --rm --entrypoint promtool \
  -v "$PWD/chart/files/alerts.yaml:/rules/alerts.yaml:ro" -v "$PWD/e2e/alerts_test.yaml:/tests/alerts_test.yaml:ro" \
  "$IMAGE" test rules /tests/alerts_test.yaml
