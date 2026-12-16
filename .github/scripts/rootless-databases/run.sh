#!/usr/bin/env bash
set -Eeuo pipefail

tests="$PWD/.github/scripts/rootless-databases"
job=$(mktemp -d "/tmp/tc-db.XXXXXXXX")
install -dm 700 "$job/socket" "$job/podman-tmp"
socket="$job/socket/podman.sock"
url="unix://$socket"
service_pid=

podman_args=(--root "$job/graph" --runroot "$job/runroot" --tmpdir "$job/podman-tmp" --cgroup-manager=cgroupfs)
pod() {
  env -u CONTAINER_HOST "$TC_PODMAN_BIN" "${podman_args[@]}" "$@"
}

cleanup() {
  local rc=$?
  trap - EXIT
  if [[ -n "$service_pid" ]]; then
    kill "$service_pid" 2>/dev/null || true
    wait "$service_pid" 2>/dev/null || true
  fi
  pod rm --all --force --volumes >/dev/null 2>&1 || true
  pod volume rm --all --force >/dev/null 2>&1 || true
  pod unshare rm -rf "$job" 2>/dev/null || rm -rf "$job" || true
  return "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

unset DOCKER_HOST DOCKER_CONTEXT DOCKER_TLS_VERIFY DOCKER_CERT_PATH TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE CONTAINER_HOST
test "$(id -u)" -ne 0
test "$("$TC_PODMAN_BIN" --version)" = "podman version 5.4.2"
cat > "$job/containers.conf" <<EOF
[engine]
runtime = "runc"
helper_binaries_dir = ["$TC_PODMAN_HELPER_DIR", "/usr/lib/podman", "/usr/libexec/podman"]
conmon_path = ["$TC_PODMAN_HELPER_DIR/conmon"]

[engine.runtimes]
runc = ["$TC_PODMAN_OCI_RUNTIME"]

[network]
network_backend = "netavark"
default_rootless_network_cmd = "slirp4netns"
EOF
export CONTAINERS_CONF_OVERRIDE="$job/containers.conf"
test "$(pod info --format '{{.Host.Security.Rootless}}')" = true

(umask 077; exec env -u CONTAINER_HOST "$TC_PODMAN_BIN" "${podman_args[@]}" system service --time=0 "$url") > "$job/service.log" 2>&1 &
service_pid=$!
for ((i = 0; i < 100; i++)); do
  if [[ -S "$socket" ]] && curl --silent --fail --unix-socket "$socket" \
    http://localhost/v5.4.2/libpod/info --output "$job/info.json"; then
    break
  fi
  sleep 0.1
done
if [[ ! -s "$job/info.json" ]]; then
  cat "$job/service.log"
  exit 1
fi
python - "$job/info.json" <<'PY'
import json
import sys
with open(sys.argv[1]) as info:
    reported = json.load(info)
    assert reported["host"]["security"]["rootless"] is True
    assert reported["version"]["Version"] == reported["version"]["APIVersion"] == "5.4.2"
PY
chmod 600 "$socket"

export CONTAINER_HOST="$url" TESTCONTAINERS_PROVIDER=podman
export TC_DB_BASE="$PWD" TC_DB_PY="$(command -v python)" TC_DB_PROBE="$tests/probe.py"
export TC_DB_SECRET="$(openssl rand -hex 21)"
export TC_DB_NAME="tc-rootless-db-${TC_DB_KIND}-$(basename "$job")"

case "$TC_DB_KIND" in
  redis) export TC_DB_IMAGE=docker.io/library/redis:7-alpine TC_DB_PORT=6379 ;;
  postgres) export TC_DB_IMAGE=docker.io/library/postgres:17-alpine TC_DB_PORT=5432 ;;
  *) echo "Unexpected database: $TC_DB_KIND" >&2; exit 2 ;;
esac

"$TC_DB_PY" "$tests/python_smoke.py"

for ((i = 0; i < 50; i++)); do
  remaining_containers=$(pod ps -aq)
  remaining_volumes=$(pod volume ls -q)
  if [[ -z "$remaining_containers" && -z "$remaining_volumes" ]]; then
    exit 0
  fi
  sleep 0.1
done
printf 'Rootless Podman resources left behind: containers=%s volumes=%s\n' \
  "$remaining_containers" "$remaining_volumes" >&2
exit 1
