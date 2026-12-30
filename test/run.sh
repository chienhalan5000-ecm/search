#!/usr/bin/env bash
# Runs the tests in containers; needs Docker only. From any directory:
#   test/run.sh up            start PostgreSQL, Kafka and the Go container
#   test/run.sh go <args>     run the go command, for example: go test -race ./...
#   test/run.sh check         format, vet, staticcheck, go.mod, known vulnerabilities
#   test/run.sh down          remove exactly what "up" created
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_IGNORE_ORPHANS=1
if [ ! -f .run/env ]; then
  mkdir -p .run
  (umask 077; printf 'SEARCH_TEST_PG_PASSWORD=%s\nSEARCH_TEST_KAFKA_PASSWORD=%s\n' \
    "$(openssl rand -hex 16)" "$(openssl rand -hex 16)" > .run/env)
fi
dc() { docker compose --env-file .run/env -f test/compose.yml "$@"; }
in_go() { docker exec ecm-dev-search-test-go-1 "$@"; }

case "${1:?up, go, check or down}" in
up)
  # The deploy keys of the private modules: variables in CI, files on the PC. Not exported, so no other command here gets them.
  platform_key=${GO_PLATFORM_KEY:-$(cat /opt/ecm/secrets/go_platform_key)}
  inbox_key=${INBOX_KEY:-$(cat /opt/ecm/secrets/inbox_key)}
  unset GO_PLATFORM_KEY INBOX_KEY
  dc up -d --build --wait search-test-postgres search-test-kafka search-test-go
  # In the container they are in memory only, during the download. One line of base64 for each key. ssh refuses a key without
  # its last line break, and `gh secret set` drops that one; `<<<` adds it.
  for key in "$platform_key" "$inbox_key"; do base64 -w0 <<< "$key"; echo; done |
    docker exec -i ecm-dev-search-test-go-1 sh -ec '
      umask 077; keys=$(mktemp -d /dev/shm/keys.XXXX); trap "rm -rf $keys" EXIT
      for name in go_platform_key inbox_key; do read -r line; echo "$line" | base64 -d > "$keys/$name"; done
      sh modules/download.sh "$keys"'
  # The password goes through stdin so it does not show in the process list of the host.
  . .run/env
  printf 'SCRAM-SHA-512=[password=%s]' "$SEARCH_TEST_KAFKA_PASSWORD" | docker exec -i ecm-dev-search-test-kafka-1 sh -c \
    '/opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9091 --alter --entity-type users --entity-name search --add-config "$(cat)"'
  # The same rights as on the platform (infra/compose/tools/model.py).
  acl() { docker exec ecm-dev-search-test-kafka-1 /opt/kafka/bin/kafka-acls.sh --bootstrap-server localhost:9091 \
    --add --allow-principal User:search "$@" >/dev/null; }
  acl --operation Read --topic pricing.events
  acl --operation Write --topic search.dlq
  acl --operation Read --group search. --resource-pattern-type prefixed
  ;;
go)
  shift
  in_go go "$@"
  ;;
check)
  unformatted=$(in_go gofmt -l .)
  [ -z "$unformatted" ] || { echo "not formatted: $unformatted" >&2; exit 1; }
  in_go go vet ./...
  in_go go mod tidy -diff
  in_go go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
  in_go go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
  ;;
down)
  dc rm -sfv search-test-postgres search-test-kafka search-test-go
  docker network rm ecm-dev-search-test
  docker volume rm ecm-dev-search-test-go
  rm -rf .run
  ;;
*)
  echo "usage: test/run.sh up | go <args> | check | down" >&2
  exit 2
  ;;
esac
