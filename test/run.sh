#!/usr/bin/env bash
# Runs the tests in containers; needs Docker only. From any directory:
#   test/run.sh up             start PostgreSQL, Kafka, Go, Node.js and PHP, download the modules and packages
#   test/run.sh exec <command> run a command in the Go container; the shared checks of the CI use it: ../ci/go/check.sh
#   test/run.sh check          all of the npm and the Composer package, released migrations
#   test/run.sh go <args>      the go command, for example: go test -race ./...; for go mod tidy the folder must belong to user 10001
#   test/run.sh npm <args>     npm, for example: npm run format
#   test/run.sh composer <args>    for example: composer exec pint php test/php, composer test -- --filter trace
#   test/run.sh down           remove exactly what "up" created
set -euo pipefail
cd "$(dirname "$0")/.."
OWNER=$(stat -c %u:%g .) # the containers write node_modules, dist, .vendor and .run here
export OWNER COMPOSE_IGNORE_ORPHANS=1
mkdir -p .run/ask
chown "$OWNER" .run .run/ask
[ -f .run/env ] || (umask 077; for name in PG KAFKA; do echo "TEST_${name}_PASSWORD=$(openssl rand -hex 16)"; done > .run/env)
. .run/env
dc() { docker compose --env-file .run/env -f test/compose.yml "$@"; }
in_go() { docker exec inbox-test-go-1 "$@"; }

npm_token=${NODE_AUTH_TOKEN:-}
unset NODE_AUTH_TOKEN # no other command here gets it

# A new database as the platform makes it for a service, with the table of this package and one of the sample service.
sample_database() {
  local url="postgres://sample_ROLE:$TEST_PG_PASSWORD@postgres:5432/sample_db?sslmode=disable"
  export APP_DATABASE_URL=${url/ROLE/app}
  { printf "\\set password '%s'\n" "$TEST_PG_PASSWORD"; cat test/sample.sql; } |
    docker exec -i inbox-test-postgres-1 psql -qX -v ON_ERROR_STOP=1
  DATABASE_URL=${url/ROLE/migrate} docker exec -e DATABASE_URL inbox-test-go-1 sh migrate.sh
}

# in_php COMMAND...: with a new database. The tests stop PostgreSQL and take the dead-letter topic or the right to write it away. They have no access to
# Docker, so they ask with a file in .run/ask, which is removed when it is done.
in_php() {
  local helper
  sample_database
  rm -f .run/ask/*
  (
    topics() { docker exec inbox-test-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9091 --topic sample.dlq "$@"; }
    rights() { docker exec inbox-test-kafka-1 /opt/kafka/bin/kafka-acls.sh --bootstrap-server localhost:9091 --topic sample.dlq \
      --allow-principal User:sample --operation Write "$@"; }
    while sleep 0.2; do
      for ask in .run/ask/*; do
        case "$ask" in
        */postgres-stop) docker stop inbox-test-postgres-1 ;;
        */postgres-start) docker start inbox-test-postgres-1 ;;
        */dlq-delete) topics --delete --if-exists ;;
        */dlq-create) topics --create --if-not-exists ;;
        */dlq-forbid) rights --remove --force ;;
        */dlq-allow) rights --add ;;
        *) continue ;;
        esac >/dev/null
        rm -f "$ask"
      done
    done
  ) &
  helper=$!
  trap 'kill $helper' EXIT
  docker exec -e APP_DATABASE_URL inbox-test-php-1 "$@"
  kill $helper
  trap - EXIT
}

case "${1:-}" in
up)
  dc up -d --build --wait
  in_go go mod download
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
  docker exec inbox-test-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9091 \
    --create --if-not-exists --topic other.php --partitions 2
  docker exec inbox-test-php-1 composer install --no-interaction --no-progress
  ;;
exec)
  shift
  in_go "$@"
  ;;
check)
  sample_database
  docker exec -e APP_DATABASE_URL inbox-test-node-1 npm run check
  docker exec inbox-test-php-1 composer validate --strict
  in_php composer check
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
composer)
  in_php "$@"
  ;;
down)
  dc down -v --rmi local
  rm -rf .run
  ;;
*)
  sed -n '2,9s/^# *//p' "$0" >&2
  exit 2
  ;;
esac
