#!/usr/bin/env bash
# Runs the tests in containers; needs Docker only. From any directory:
#   test/run.sh up             start PostgreSQL, Kafka, Go and Node.js, download the modules and packages
#   test/run.sh check          format, vet, staticcheck, go.mod, known vulnerabilities, all of the npm package, released migrations
#   test/run.sh go <args>      the go command, for example: go test -race ./...
#   test/run.sh tidy           go mod tidy, with access to go-platform; the folder must belong to user 10001
#   test/run.sh npm <args>     npm, for example: npm run format
#   test/run.sh down           remove exactly what "up" created
set -euo pipefail
cd "$(dirname "$0")/.."
OWNER=$(stat -c %u:%g .) # Node.js writes node_modules and dist here
export OWNER COMPOSE_IGNORE_ORPHANS=1
mkdir -p .run
[ -f .run/env ] || (umask 077; for name in PG KAFKA; do echo "TEST_${name}_PASSWORD=$(openssl rand -hex 16)"; done > .run/env)
. .run/env
dc() { docker compose --env-file .run/env -f test/compose.yml "$@"; }
in_go() { docker exec inbox-test-go-1 "$@"; }

# download COMMAND...: runs it in the Go container with the deploy key of go-platform, a variable in CI and a file on the PC.
# There the key is in memory only and gone when the command ends. ssh refuses a key without its last line break, and
# `gh secret set` drops that one. The public key of github.com is the one on https://api.github.com/meta.
download() {
  printf '%s\n' "${platform_key:-$(cat /opt/ecm/secrets/go_platform_key)}" | docker exec -i inbox-test-go-1 sh -ec '
    umask 077; d=$(mktemp -d /dev/shm/key.XXXX); trap "rm -rf $d" EXIT; cat > "$d/key"
    echo "github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl" > "$d/known_hosts"
    export GIT_SSH_COMMAND="ssh -i $d/key -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=$d/known_hosts"
    "$@"' sh "$@"
}
platform_key=${GO_PLATFORM_KEY:-}
npm_token=${NODE_AUTH_TOKEN:-}
unset GO_PLATFORM_KEY NODE_AUTH_TOKEN # no other command here gets them

# A new database as the platform makes it for a service, with the table of this package and one of the sample service.
sample_database() {
  local url="postgres://sample_ROLE:$TEST_PG_PASSWORD@postgres:5432/sample_db?sslmode=disable"
  export APP_DATABASE_URL=${url/ROLE/app}
  { printf "\\set password '%s'\n" "$TEST_PG_PASSWORD"; cat test/sample.sql; } |
    docker exec -i inbox-test-postgres-1 psql -qX -v ON_ERROR_STOP=1
  DATABASE_URL=${url/ROLE/migrate} docker exec -e DATABASE_URL inbox-test-go-1 sh migrate.sh
}

case "${1:-}" in
up)
  dc up -d --build --wait
  download go mod download
  printf '%s' "${npm_token:-$(cat /opt/ecm/secrets/github_packages_read)}" |
    docker exec -i inbox-test-node-1 sh -c 'NODE_AUTH_TOKEN=$(cat) exec npm ci'
  # The password goes through stdin so it does not show in the process list of the host.
  printf 'SCRAM-SHA-512=[password=%s]' "$TEST_KAFKA_PASSWORD" | docker exec -i inbox-test-kafka-1 sh -c \
    '/opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9091 --alter --entity-type users --entity-name sample --add-config "$(cat)"'
  # The same rights as on the platform (infra/compose/tools/model.py), for a service with the name sample.
  acl() { docker exec inbox-test-kafka-1 /opt/kafka/bin/kafka-acls.sh --bootstrap-server localhost:9091 \
    --add --allow-principal User:sample "$@" >/dev/null; }
  acl --operation Read --topic other. --resource-pattern-type prefixed
  acl --operation Write --topic sample.dlq
  acl --operation Read --group sample. --resource-pattern-type prefixed
  ;;
check)
  unformatted=$(in_go gofmt -l .)
  [ -z "$unformatted" ] || { echo "not formatted: $unformatted" >&2; exit 1; }
  in_go go vet ./...
  in_go go mod tidy -diff
  in_go go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
  in_go go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
  sample_database
  docker exec -e APP_DATABASE_URL inbox-test-node-1 npm run check
  # dbmate does not run a file again, so a released one must stay as it is. git runs in the container, as the owner of the folder;
  # on the host it can refuse the folder of another user.
  repo() { docker exec -u "$OWNER" inbox-test-go-1 git "$@"; }
  repo rev-parse -q --verify HEAD >/dev/null
  if previous=$(repo describe --tags --abbrev=0 --match 'v*' HEAD^ 2>/dev/null); then
    changed=$(repo diff --name-only --diff-filter=MDR "$previous" -- migrations)
    [ -z "$changed" ] || { echo "released in $previous, write a new migration instead of changing: $changed" >&2; exit 1; }
  else
    grep -q '"version": "0.1.0"' package.json || { echo "no tag of an earlier release; fetch the tags" >&2; exit 1; }
  fi
  ;;
go)
  in_go "$@"
  ;;
npm)
  sample_database
  docker exec -e APP_DATABASE_URL inbox-test-node-1 "$@"
  ;;
tidy) # adds what a new import needs; the only other command that may read the private repo
  download go mod tidy
  ;;
down)
  dc down -v --rmi local
  rm -rf .run
  ;;
*)
  sed -n '2,8s/^# *//p' "$0" >&2
  exit 2
  ;;
esac
