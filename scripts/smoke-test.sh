#!/bin/sh
# Starts an image and checks that it becomes healthy and serves the UI and API.
# Usage: scripts/smoke-test.sh <image>
set -eu
image=$1
name=kafscope-smoke-$$
docker run -d --name "$name" -p 127.0.0.1:18080:8080 "$image" >/dev/null
trap 'docker rm -f "$name" >/dev/null' EXIT

for _ in $(seq 1 30); do
  status=$(docker inspect -f '{{.State.Health.Status}}' "$name")
  [ "$status" = healthy ] && break
  sleep 1
done
if [ "$status" != healthy ]; then
  docker logs "$name"
  echo "The container did not become healthy: $status"
  exit 1
fi

curl -fsS http://127.0.0.1:18080/api/v1/health
echo
curl -fsS http://127.0.0.1:18080/ | grep -q '<div id="root">'
echo "UI and API answer"
