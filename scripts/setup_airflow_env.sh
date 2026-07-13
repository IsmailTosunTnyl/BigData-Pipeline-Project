#!/bin/bash
# Generate docker/.env with the two machine-specific values the Airflow
# compose file needs:
#   DOCKER_GID     - gid of the host docker group (socket access for DockerOperator)
#   HOST_REPO_DIR  - absolute repo path on the host (DockerOperator bind mounts)
#
# Run once before: docker compose -f docker/docker-compose-airflow.yml up -d

set -euo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DOCKER_GID="$(getent group docker | cut -d: -f3)"

cat > "$REPO_DIR/docker/.env" <<EOF
DOCKER_GID=$DOCKER_GID
HOST_REPO_DIR=$REPO_DIR
EOF

echo "Wrote $REPO_DIR/docker/.env:"
cat "$REPO_DIR/docker/.env"
