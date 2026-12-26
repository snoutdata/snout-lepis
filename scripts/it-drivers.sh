#!/usr/bin/env bash
# Real drivers through a cluster's router: asyncpg, pgx, pgJDBC, node-postgres and psycopg 3 with its
# pipeline mode, and the nested transactions of Django and Rails. Each does what its users do (prepared
# statements, cursors, batches, COPY both ways, errors in the middle, savepoints) and says what is not as
# Postgres answers it. The same checks run against a plain
# Postgres first, so a check that is wrong itself shows; then against a router with one server, and with
# two servers, the table's rows on both. What a cluster refuses on two servers (several rows' statements
# in one batch, 0A000) is checked as a refusal: said at once, and the connection good after it.
# On the way to the plain Postgres drivers/ends.py writes down what each driver sends with the end of a
# transaction (ends.log): something new fails the run.
#
#   bash scripts/it-drivers.sh [major] [router image]
#
# ONLY=asyncpg,pgx runs those alone. LOG_DIR keeps the drivers' output and the routers' logs.
set -euo pipefail
major="${1:-19}"
image="${2:-snout-lepis:local}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
src="$here/../src"
run="lepis-dr-$$"
net="$run-net"
pg="docker.io/library/postgres:$major"
logs="${LOG_DIR:-$(mktemp -d)}"; mkdir -p "$logs"
app_pw="$(openssl rand -hex 16)" svc_pw="$(openssl rand -hex 16)" token="$(openssl rand -hex 20)"
all=("$run-plain" "$run-one" "$run-two" "$run-two2" "$run-rone" "$run-rtwo")
engine=docker
. "$here/limits.sh"
cleanup() {
	within_off
	for r in one two; do docker logs "$run-r$r" > "$logs/router-$r.log" 2>&1 || true; done
	docker ps -aq -f "name=^$run-c-" | xargs docker rm -f >/dev/null 2>&1 || true
	docker rm -fv "${all[@]}" "$run-ends" >/dev/null 2>&1 || true
	docker network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT
# The drivers' images are built in it the first time; each driver has 45 s of its own.
within 1200 "this run"
fail() { echo "FAIL: $*" >&2; exit 1; }
on() { local n="$1"; shift; docker exec -i "$n" psql -X -q -At -v ON_ERROR_STOP=1 -U postgres -d app "$@"; }

# The drivers' images, tagged by what they are made of: a second run reuses them.
client() { # <name>, its Containerfile on stdin
	local f tag; f="$(cat)"; tag="lepis-driver-$1:$(cat "$here"/drivers/* <(echo "$f") | shasum | cut -c1-12)"
	docker image inspect "$tag" >/dev/null 2>&1 || docker build -q -t "$tag" -f - "$here/drivers" <<<"$f" >/dev/null || fail "no image for $1"
	echo "$tag" > "$logs/$1.image"
}
images=()
client asyncpg <<'F' &
FROM python:3.12-alpine
RUN pip install --no-cache-dir asyncpg==0.30.0
COPY asyncpg_check.py ends.py /
ENTRYPOINT ["python", "/asyncpg_check.py"]
F
images+=($!)
client psycopg <<'F' &
FROM python:3.12-slim
RUN pip install --no-cache-dir 'psycopg[binary]==3.2.13'
COPY psycopg_check.py /
ENTRYPOINT ["python", "/psycopg_check.py"]
F
images+=($!)
client pgx <<'F' &
FROM golang:1.25-alpine
WORKDIR /src
RUN go mod init check && go get github.com/jackc/pgx/v5@v5.8.0
COPY main.go .
RUN go mod tidy && go build -o /check .
ENTRYPOINT ["/check"]
F
images+=($!)
client jdbc <<'F' &
FROM eclipse-temurin:21-jdk
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /pg.jar
COPY Check.java /
RUN javac -cp /pg.jar -d / /Check.java
ENTRYPOINT ["java", "-cp", "/:/pg.jar", "Check"]
F
images+=($!)
client pg <<'F' &
FROM node:22-alpine
WORKDIR /check
RUN npm init -y >/dev/null && npm install --silent pg@8.13.1 pg-copy-streams@6.0.6 pg-cursor@2.12.1
COPY check.mjs .
ENTRYPOINT ["node", "check.mjs"]
F
images+=($!)
client django <<'F' &
FROM python:3.12-slim
RUN pip install --no-cache-dir django==6.1.4 'psycopg[binary]==3.3.11'
COPY django_check.py /
ENTRYPOINT ["python", "/django_check.py"]
F
images+=($!)
client rails <<'F' &
FROM ruby:3.4
RUN gem install --silent --no-document activerecord:8.1.4.1 pg:1.7.1
COPY rails_check.rb /
ENTRYPOINT ["ruby", "/rails_check.rb"]
F
images+=($!)
docker network create "$net" >/dev/null
for n in plain one two two2; do
	docker run -d --name "$run-$n" --network "$net" -e POSTGRES_PASSWORD=x -e POSTGRES_DB=app \
		-e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 "$pg" \
		-c password_encryption=scram-sha-256 -c wal_level=logical -c max_prepared_transactions=64 >/dev/null
done
# Up over TCP: the server that runs while the database is made listens on its socket alone.
for n in plain one two two2; do
	for i in $(seq 1 120); do docker exec "$run-$n" psql -h 127.0.0.1 "postgres://postgres:x@127.0.0.1/app" -Atc 'select 1' >/dev/null 2>&1 && break; [ "$i" = 120 ] && fail "$n did not come up"; sleep 0.25; done
	echo "select format('create role lepis login superuser password %L', :'svc') \gexec
		select format('create role app login password %L', :'app') \gexec
		grant create on schema public to app" | on "$run-$n" -v svc="$svc_pw" -v app="$app_pw"
done
for n in plain one two; do on "$run-$n" -c "set role app; create table public.t (id bigint primary key, v text); create table public.nested (id bigint primary key)"; done
for n in one two; do
	for f in catalog.sql catalog_2pc.sql catalog_jobs.sql; do on "$run-$n" -f - < "$src/$f" >/dev/null 2>&1; done
	on "$run-$n" -c "insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state, server_version_num, labels)
		select 1, 'home', '$run-$n', 5432, 'app', 'disable', 'home', 'active', current_setting('server_version_num')::int,
		jsonb_build_object('peer_host', '$run-$n') where not exists (select from lepis.node where kind = 'home')"
	docker run -d --name "$run-r$n" --network "$net" -e LEPIS_HOME="$run-$n:5432" -e LEPIS_HOME_SSLMODE=disable \
		-e LEPIS_SERVICE_USER=lepis -e LEPIS_SERVICE_PASSWORD="$svc_pw" -e LEPIS_SERVICE_DATABASE=app \
		-e LEPIS_ADMIN_ADDR=127.0.0.1:7432 -e LEPIS_ADMIN_TOKEN="$token" -e LEPIS_LOG=info -e NO_COLOR=1 "$image" >/dev/null
done
adm() { docker run --rm --network "container:$run-rtwo" --entrypoint curl "$(cat "$logs/curl.image")" -sS --max-time 20 -H "Authorization: Bearer $token" "$@"; }
echo "curlimages/curl:8.11.1" > "$logs/curl.image"
for n in one two; do
	for i in $(seq 1 80); do docker logs "$run-r$n" 2>&1 | grep -q "runs the cluster's jobs" && break; [ "$i" = 80 ] && fail "the router of $n did not come up: $(docker logs --tail 3 "$run-r$n" 2>&1)"; sleep 0.25; done
done
op() {
	local a id s
	a="$(adm -d "$1" http://127.0.0.1:7432/v1/jobs)"; id="$(sed -nE 's/.*"job": *([0-9]+).*/\1/p' <<<"$a" | head -1)"
	[ -n "$id" ] || fail "refused: $1 -> $a"
	for _ in $(seq 1 240); do
		s="$(on "$run-two" -c "select state || coalesce(' ' || error, '') from lepis.job where id = $id")"
		case "$s" in done*) return ;; failed*|cancelled*) fail "$1: $s" ;; esac
		sleep 0.25
	done
	fail "$1: not done within 60 s"
}
op "{\"op\":\"node.add\",\"name\":\"n2\",\"host\":\"$run-two2\",\"port\":5432,\"dbname\":\"app\",\"sslmode\":\"disable\"}"
op '{"op":"keyspace.create","name":"k","key_type":"bigint","ranges":2,"nodes":["home","n2"]}'
op '{"op":"table.distribute","table":"public.t","column":"id","keyspace":"k","chunks":4}'
op '{"op":"table.distribute","table":"public.nested","column":"id","keyspace":"k","chunks":4}'
for i in "${images[@]}"; do wait "$i" || fail "a driver's image was not made"; done
IFS=, read -r -a drivers <<<"${ONLY:-asyncpg,psycopg,pgx,jdbc,pg,django,rails}"
one() { # <driver> <where> <host>
	local dsn="postgres://app:$app_pw@$3:5432/app"
	[ "$1" = jdbc ] && dsn="jdbc:postgresql://$3:5432/app?user=app&password=$app_pw"
	[[ "$1" =~ ^(pgx|psycopg|rails)$ ]] && dsn="$dsn?sslmode=disable"
	# A driver that hangs is stopped: each needs a few seconds.
	local c="$run-c-$1-$2" watch
	docker create --name "$c" --network "$net" "$(cat "$logs/$1.image")" "$dsn" "$2" >/dev/null
	(sleep 45; echo "WRONG $2 $1 hung: stopped after 45 s" >> "$logs/$1-$2.late"; docker kill "$c") >/dev/null 2>&1 & watch=$!
	disown
	docker start -a "$c" > "$logs/$1-$2.log" 2>&1 || echo "$1 $2" >> "$logs/failed"
	kill "$watch" 2>/dev/null || true
	cat "$logs/$1-$2.late" >> "$logs/$1-$2.log" 2>/dev/null || true
	grep -E '^WRONG|right, ' "$logs/$1-$2.log" || { echo "WRONG $2 $1 said nothing: $(tail -2 "$logs/$1-$2.log" | tr '\n' ' ')"; echo "$1 $2" >> "$logs/failed"; }
}
rm -f "$logs/failed" "$logs"/*.late
docker run -d --name "$run-ends" --network "$net" --entrypoint python "$(cat "$logs/asyncpg.image")" /ends.py 5432 "$run-plain" 5432 >/dev/null
for i in $(seq 1 40); do docker logs "$run-ends" 2>&1 | grep -q listening && break; [ "$i" = 40 ] && fail "drivers/ends.py did not start: $(docker logs "$run-ends" 2>&1 | tail -2)"; sleep 0.25; done
# The drivers one after another in each place (they share the table), the places at the same time.
for w in "plain $run-ends" "one-server $run-rone" "two-servers $run-rtwo"; do
	(for d in "${drivers[@]}"; do one "$d" $w; done) &
done
wait
rows="$(on "$run-two2" -c "select count(*) from pg_class where relname like 't%' and relkind = 'r' and pg_relation_size(oid) > 0")"
[ "$rows" -gt 0 ] || fail "the second server never held a row, so 'two servers' showed nothing"
docker logs "$run-ends" > "$logs/ends.log" 2>&1
grep -q '^known ' "$logs/ends.log" || fail "no end of a transaction seen: $(tail -2 "$logs/ends.log")"
! grep '^NEW ' "$logs/ends.log" || fail "a driver sends that with the end of a transaction, and tests/cluster_portal.rs has no case of it"
[ ! -s "$logs/failed" ] || fail "not as Postgres: $(sort -u "$logs/failed" | paste -sd, -) (logs in $logs)"
echo "OK: ${drivers[*]}, on one server and on two, as on a plain Postgres (logs in $logs)"
