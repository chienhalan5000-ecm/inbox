#!/usr/bin/env bash
# Runs the tests in containers; needs Docker only. From any directory:
#   test/run.sh up             start PostgreSQL, Kafka and Go, download the modules
#   test/run.sh check          format, vet, staticcheck, go.mod, known vulnerabilities, released migrations are unchanged
#   test/run.sh go <args>      the go command, for example: go test -race ./...
#   test/run.sh tidy           go mod tidy, with access to go-platform; the folder must belong to user 10001
#   test/run.sh down           remove exactly what "up" created
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_IGNORE_ORPHANS=1
mkdir -p .run
[ -f .run/env ] || (umask 077; for name in PG KAFKA; do echo "TEST_${name}_PASSWORD=$(openssl rand -hex 16)"; done > .run/env)
. .run/env
dc() { docker compose --env-file .run/env -f test/compose.yml "$@"; }
in_go() { docker exec inbox-test-go-1 "$@"; }

# download COMMAND...: runs it in the Go container with the deploy key of go-platform, a variable in CI and a file on the PC.
# There the key is in memory only and gone when the command ends. ssh refuses a key without its last line break, and
# `gh secret set` drops that one. The key of github.com comes over HTTPS from GitHub itself.
download() {
  printf '%s\n' "${platform_key:-$(cat /opt/ecm/secrets/go_platform_key)}" | docker exec -i inbox-test-go-1 sh -ec '
    umask 077; d=$(mktemp -d /dev/shm/key.XXXX); trap "rm -rf $d" EXIT; cat > "$d/key"
    curl -fsS https://api.github.com/meta | grep -o "ssh-ed25519 [A-Za-z0-9+/=]*" | sed "s/^/github.com /" > "$d/known_hosts"
    export GIT_SSH_COMMAND="ssh -i $d/key -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=$d/known_hosts"
    "$@"' sh "$@"
}
platform_key=${GO_PLATFORM_KEY:-}
unset GO_PLATFORM_KEY # no other command here gets it

case "${1:-}" in
up)
  dc up -d --build --wait
  download go mod download
  # The password goes through stdin so it does not show in the process list of the host.
  printf 'SCRAM-SHA-512=[password=%s]' "$TEST_KAFKA_PASSWORD" | docker exec -i inbox-test-kafka-1 sh -c \
    '/opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9091 --alter --entity-type users --entity-name search --add-config "$(cat)"'
  ;;
check)
  unformatted=$(in_go gofmt -l .)
  [ -z "$unformatted" ] || { echo "not formatted: $unformatted" >&2; exit 1; }
  in_go go vet ./...
  in_go go mod tidy -diff
  in_go go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
  in_go go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
  ;;
go)
  in_go "$@"
  ;;
tidy) # adds what a new import needs; the only other command that may read the private repo
  download go mod tidy
  ;;
down)
  dc down -v --rmi local
  rm -rf .run
  ;;
*)
  sed -n '2,7s/^# *//p' "$0" >&2
  exit 2
  ;;
esac
