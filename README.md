# inbox

How an ECM service receives events: a Kafka consumer handles every event once, retries, keeps the order of one key and moves what cannot
be handled to a dead-letter topic. This repository has all parts under one version, because they change together: the table
`processed_event`, and the consumer for Go and for NestJS that writes to it. Reasons: ADR 0009, ADR 0015 and ADR 0026 in `infra/docs/adr`.
Only a service that receives events installs it. The sending side is `outbox`.

| Part | What it is |
|---|---|
| `migrations/`, `migrate.sh` | The table and its rights. dbmate runs it as `<svc>_migrate`, with a list of its own, `inbox_migrations` |
| `consumer.go` | `inbox.NewConsumer(...)` for Go with pgx and franz-go. Settings and the classes of database errors come from `go-platform` |
| `src/index.ts` | `EventConsumer` for NestJS with Kysely and `@platformatic/kafka`. The database comes from `nest-platform` |

Laravel is ECM-73.

## What the consumer promises

- An event is stored once, however often it is delivered: `event_id` is saved in the transaction of the handler.
- Events of one key are handled in order. A failing event holds up only its own partition.
- An offset is committed only after the transaction, or after Kafka has confirmed the dead letter.
- A message without a valid `event_id`, `type` or `version` (1 to 2^53-1) goes to the dead-letter topic at once. A type without a handler is
  skipped and counted.
- A dead letter is the unchanged message with the headers `dlq_reason`, `dlq_topic`, `dlq_partition` and `dlq_offset`. Its `event_id` is not
  saved, so it can be sent again after a repair. It holds the whole payload, and Kafka keeps the `.dlq` topics without a time limit, so an
  event carries ids and no personal data.
- A row of `processed_event` lives 30 days, longer than Kafka keeps a message (at most 8 days, set by `infra/compose/tools/provision.py`). So an
  event that comes again is skipped, except one that is sent again after 30 days, for example from a backup: then only the version protects.
- A partition that waits holds a limited amount of messages: about 512 kB in Go, about 1 MB in NestJS.

## Write a handler

A handler gets a transaction and must do all its work in it, because it can run more than once. It compares versions in the SQL, and
answers false when a newer version is already there. It must not catch an error of PostgreSQL and go on in the same transaction without a
savepoint: every later statement then fails with `25P02`, which counts as an outage, and the partition waits for ever. In NestJS it needs well below 15 seconds, or the group takes the partition away.
Its error decides what happens to the message:

| Go | NestJS | What happens |
|---|---|---|
| an error of `Decode`, or one that wraps `inbox.ErrUnreadable` | `Unreadable` | dead-letter topic at once |
| an error that wraps `platform.ErrUnavailable` | `StoreUnavailable` | the partition waits. Use it when a store other than PostgreSQL, such as MongoDB, does not answer; without it an outage moves good events to the dead-letter topic |
| any other error, or a refusal of PostgreSQL because of the data | the same | 5 attempts in about 3 seconds, then the dead-letter topic |
| a PostgreSQL that is away, full, or lacks a table or a right | the same | the partition waits; the handler has to do nothing |

Error texts go to the log and the dead letter, so they must not quote the payload. `Decode` names a field only when the struct declares it,
and gives the byte otherwise, because the name can be a key that the sender made up. Below a type with an `UnmarshalJSON` of its own both count from the start of that value,
not of the payload. Go hides the values in errors of pgx,
`strconv` and `net/url`, not those in errors of other packages such as `encoding/json`. NestJS shows only the text of `Unreadable` and `StoreUnavailable`; of every other error it shows
the name, the code and the line. An error line `Event moved to the dead-letter topic` follows the warning `Event goes to the dead-letter topic`.
The warning alone means that Kafka does not take it, for example because the topic is missing, and the partition waits.

**Go**, in the worker of the service. `Run` ends when the context ends, `Ready` belongs to `/readyz`:

    consumer, err := inbox.NewConsumer(cfg.Kafka, db, "search.worker", []string{"pricing.events"}, "search.dlq",
        map[string]inbox.Handler{"pricing.price.changed": priceChanged})
    consumer.Run(stop)

**NestJS**, one provider in the worker. It starts and stops with the application:

    { provide: EventConsumer, inject: [Database], useFactory: (database: Database) => new EventConsumer({
        brokers, username, password, database, service: 'catalog', topics: ['seller.events'],
        handlers: { 'seller.shop.approved': shopApproved } }) }

Something has to call `app.close()` on SIGTERM: `start` of `nest-platform` does. When the consumer cannot go on, it ends the process with code 1 and the container starts again.

The Kafka user of the service needs Read on the topics, Read on the groups `<svc>.` and Write on `<svc>.dlq`: `infra/compose/tools/model.py`.

## Old rows

The consumer calls `inbox_cleanup()` at its start and every hour, in the background. Each call deletes at most 5,000 rows, and one worker at a time
does it. The service itself can read and add rows of `processed_event`, not change or delete them. Look for the warning
`old rows of processed_event not deleted`: the events go on, but the table grows until the cause is gone. The 30 days are in the function, so another
number is a new migration, and never below what the topics keep. What it costs: `bench/RESULTS.md`.

## Watch

Both count, per topic, under the meter `ecm/inbox`: `ecm.consumer.applied`, `stale`, `duplicate`, `unknown` and `dead_lettered`. Alert when
`dead_lettered` grows. Go also reports `ecm.consumer.delay`, the age in seconds of the oldest event in work (alert above 60), and
`ecm.consumer.lag`. The delay is 0 when the consumer is not connected, so watch `/readyz` as well. The counters of NestJS reach nobody
until `nest-platform` exports metrics.

## Install

**Go**, from the git tag:

    go get github.com/chienhalan5000-ecm/inbox@v0.1.2 && go mod tidy

This repo and `go-platform` are private, and a deploy key of GitHub opens one repo only. So a service needs one key and one host name per
repo: copy nothing by hand, see `modules/download.sh`, the `Dockerfile` and `test/run.sh` in `search`.

**NestJS**, from GitHub Packages. `.npmrc`, the workflows and the Dockerfile are the same as for `nest-platform`, see its README:

    npm install --save-exact @chienhalan5000-ecm/inbox@0.1.2

### Give a new service access

- **Go:** on the VPS, `infra/tools/git/deploy-key.sh give <service> go-platform inbox`. It stores `GO_PLATFORM_KEY` and `INBOX_KEY` in the repo of the
  service, for Actions and for Dependabot. The workflows hand them to the shared ones as `go_platform_key` and `inbox_key`. On the PC the keys
  are in `/opt/ecm/secrets`; `infra/compose/services/<service>.yaml` names them as build secrets.
- **NestJS:** the owner adds the repo on the web, in the settings of this package, "Manage Actions access", role Read.

A new private package gets its own key with `deploy-key.sh new <package>`.

## Run the migrations

`migrate.sh` needs dbmate and `DATABASE_URL` with the role `<svc>_migrate`. It comes with the installed package, so the table and the consumer
always have the same version. The inbox first, then the migrations of the service, in the `migrate` image and in the tests:

    sh "$(go list -m -f '{{.Dir}}' github.com/chienhalan5000-ecm/inbox)/migrate.sh"    # Go
    sh node_modules/@chienhalan5000-ecm/inbox/migrate.sh                               # NestJS

A database that already has the table from a migration of the service stops with `relation "processed_event" already exists`, and nothing
is lost. It needs the list first, once, as `<svc>_migrate`:

    BEGIN;
    CREATE TABLE IF NOT EXISTS inbox_migrations (version varchar PRIMARY KEY);
    INSERT INTO inbox_migrations VALUES ('20261224000001');
    REVOKE ALL ON inbox_migrations FROM PUBLIC, <svc>_app;
    COMMIT;

Do it before the first run of the new `migrate` image. After a run without it the list exists, is empty, and the app role can write to it until
the step is done.

## Change it

- **The table:** add a file to `migrations/`. Never change one that is in a release: dbmate does not run it again, and `test/run.sh check`
  compares with the last tag. A new column allows NULL or has a default, because the old version of a service still writes while the new one
  is deployed. Give the app role the right on it in the same file.
- **A rule of the consumer:** change both languages and their tests. The tests that kill the Go consumer, move its partitions
  and cut its connections run through the worker of `search`, so try a change there before the release: `go get ...@<commit>`.
- **A new version of `@platformatic/kafka`:** `PausingConsumer` in `src/index.ts` overrides a method that is not documented. The test with 40 MB
  shows whether it still works. Read `infra/labs/kafka-client-nestjs/RESULTS.md` first.

## Release

1. In the pull request raise `version`: `test/run.sh npm version 0.1.3 --no-git-tag-version`. While it starts with 0, the second number is for a
   change that a service has to react to, the third for everything else.
2. After the merge tag that commit: `git fetch origin && git tag -a v0.1.3 -m "What changed" origin/main && git push origin v0.1.3`. CI runs
   the tests again and publishes the npm package. Go reads the tag.
3. Every service takes it by a pull request of its own.

Never move a tag, and a published version cannot be published again: a mistake gets a new number.

## Test

Docker is enough, on the PC, in a copy of this repo that belongs to user 10001. The tests use a real PostgreSQL and Kafka.

    test/run.sh up
    ../infra/ci/go/check.sh             # format, vet, staticcheck, go.mod, known vulnerabilities of the Go module, as in CI
    test/run.sh check                   # all of the npm package, released migrations
    test/run.sh go test -race ./...     # the Go consumer and the table
    test/run.sh npm run format
    test/run.sh down

`bench/run.sh` measures what the cleanup costs the events that are handled meanwhile. Nothing else may run on the machine then.

Elsewhere `up` needs `GO_PLATFORM_KEY`, the deploy key of `go-platform`, and `NODE_AUTH_TOKEN`, a token that reads GitHub Packages.
