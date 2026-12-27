#!/usr/bin/env bash
# The integration tests against a real Postgres, plus the checks only a real libpq can make
# (protocol 3.2, direct TLS), from psql in the Postgres container.
#
#   bash scripts/it.sh          postgres:19
#   bash scripts/it.sh 17       postgres:17
#
# Lepis supports Postgres 17, 18 and 19 as nodes (L1); 19 is the default, the others by name.
#
# Everything it starts is named for this run (lepis-it-<pid>-*) and removed after, by name, with
# its anonymous data volumes (`rm -v`): without it every run left five Postgres volumes behind.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
stack="$(cd "$here/.." && pwd)"
engine="${STACK_ENGINE:-docker}"
major="${1:-19}"
if [ "$major" -lt 17 ]; then
	echo "Lepis needs Postgres 17 or later on every node (L1); asked for $major" >&2
	exit 2
fi
run="lepis-it-$$"
net="$run-net"
pg="$run-pg"
router="$run-router"
ref="$run-ref"
# The Phase 1 cluster: its own three nodes, so its catalog never meets the Phase 0 tests.
cluster=("$run-c1" "$run-c2" "$run-c3")
# The home node's streaming standby, the read replica of tests/cluster_replica.rs.
replica="$run-c1r"
# The one-node cluster pgJDBC goes through.
jdbc_home="$run-jdbc"
jdbc_router="$run-jdbc-router"

. "$here/limits.sh"
# A red test holds nothing back: every program runs, and the end names the red ones.
red=""
goes_on() {
	local names
	{
		# Shown as it comes; what is kept are the names cargo gives at the end of each program and of all.
		names="$({ "$@" 2>&1 || echo "goes_on: it ended with $?"; } | awk '
			{ print | "cat >&3"; fflush("cat >&3") }
			/^failures:$/ { f = 1; next }
			/^test result/ { f = 0 }
			f && /^    [^ ]+$/ { print "  test " $1 }
			/^ +`-p .* --test / { print "  program " $NF }
			/^goes_on: / { print "  " $0 }')"
	} 3>&1
	[ -z "$names" ] || red="$red$names"$'\n'
}
# The script's end: 1 after a red test, or with what the checks behind the tests say.
ends() {
	if [ -n "$red" ]; then
		echo "FAILED:" >&2
		printf '%s' "$red" | tr -d '`' >&2
		exit 1
	fi
	exit "${1:-0}"
}
cleanup() {
	within_off
	"$engine" rm -fv "$pg" "$ref" "$router" "$replica" "$jdbc_home" "$jdbc_router" "${cluster[@]}" >/dev/null 2>&1 || true
	"$engine" network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT

within 300 "the servers' start"
"$engine" network create "$net" >/dev/null
# Lepis needs SCRAM on every node (L11), said explicitly rather than left to the image default.
"$engine" run -d --name "$pg" --network "$net" -e POSTGRES_PASSWORD=x \
	-e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 \
	"docker.io/library/postgres:$major" -c password_encryption=scram-sha-256 >/dev/null
# The oracle's reference: a separate plain Postgres holding the same data (tests/oracle.rs). It takes
# PREPARE TRANSACTION as the cluster's servers do, which cluster_first.rs compares.
"$engine" run -d --name "$ref" --network "$net" -e POSTGRES_PASSWORD=x \
	-e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 \
	"docker.io/library/postgres:$major" -c password_encryption=scram-sha-256 \
	-c max_prepared_transactions=64 >/dev/null
for c in "${cluster[@]}"; do
	"$engine" run -d --name "$c" --network "$net" -e POSTGRES_PASSWORD=x \
		-e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 \
		"docker.io/library/postgres:$major" -c password_encryption=scram-sha-256 \
		-c wal_level=logical -c max_prepared_transactions=64 >/dev/null
done
for c in "$pg" "$ref" "${cluster[@]}"; do
	for _ in 1 2; do
		until "$engine" exec "$c" psql -U postgres -Atc 'select 1' >/dev/null 2>&1; do sleep 1; done
		sleep 2
	done
done
# The home lets its standby in, which copies it (pg_basebackup -R) and streams from it. A standby
# needs max_prepared_transactions at least the primary's. Its postmaster is not the container's
# PID 1 (no exec), so tests/cluster_replica.rs can kill it as a crash would.
"$engine" exec "${cluster[0]}" sh -c 'echo "host replication all all scram-sha-256" >> "$(psql -U postgres -Atc "show hba_file")" && psql -U postgres -Atc "select pg_reload_conf()" >/dev/null'
"$engine" run -d --name "$replica" --network "$net" --user postgres --entrypoint bash \
	"docker.io/library/postgres:$major" -c "pg_basebackup -d 'host=${cluster[0]} user=postgres password=x' \
	-D /tmp/standby -R -X stream -c fast && chmod 700 /tmp/standby \
	&& postgres -D /tmp/standby -c max_prepared_transactions=64; echo \"the standby exited \$?\"" >/dev/null
for i in $(seq 1 120); do
	[ "$("$engine" exec "$replica" psql -U postgres -Atc 'select pg_is_in_recovery()' 2>/dev/null)" = t ] && break
	[ "$i" = 120 ] && { echo "the home's standby never came up:" >&2; "$engine" logs "$replica" >&2; exit 1; }
	sleep 1
done

# Built first, so the tests' own limits hold no build.
within 2700 "building the tests"
STACK_DEV_ARGS="--name $run-build" bash "$stack/scripts/dev.sh" cargo test -q -p snout-lepis --no-run

echo "== cargo tests against postgres:$major" >&2
# LEPIS_IT_ONLY=follow_lost (any file named here) runs just that file, and no cluster test.
single=(passthrough oracle unconfirmed follow follow_lost aside_standby home_passthrough copy_router)
single_tests=()
for t in "${single[@]}"; do
	if [ -z "${LEPIS_IT_ONLY:-}" ] || [ "$t" = "$LEPIS_IT_ONLY" ]; then
		single_tests+=(--test "$t")
	fi
done
if [ "${#single_tests[@]}" -gt 0 ]; then
within 600 "the single-server tests"
STACK_DEV_ARGS="--network $net -e LEPIS_IT_HOME=$pg:5432 -e LEPIS_ORACLE_REFERENCE=$ref:5432 -e LEPIS_IT_HOME_REPLICA=$replica:5432" \
	goes_on bash "$stack/scripts/dev.sh" cargo test --no-fail-fast -p snout-lepis "${single_tests[@]}" -- --test-threads 4 --nocapture
fi
[ -z "${LEPIS_IT_ONLY:-}" ] || [ "${#single_tests[@]}" = 0 ] || ends

# Every tests/cluster*.rs runs here, one binary after another (each redistributes the data it
# needs). LEPIS_IT_ONLY=cluster_scatter runs just that file; LEPIS_IT_SKIP_PSQL=1 stops after.
echo "== the three-node cluster" >&2
cluster_tests=()
for f in "$here"/../tests/cluster*.rs; do
	t="$(basename "$f" .rs)"
	if [ -z "${LEPIS_IT_ONLY:-}" ] || [ "$t" = "$LEPIS_IT_ONLY" ]; then
		cluster_tests+=(--test "$t")
	fi
done
# The tests' routers run on the tests' own threads, which get the stack the router's threads have (parse.rs).
cluster_run() {
	STACK_DEV_ARGS="--network $net -e RUST_MIN_STACK=8388608 -e LEPIS_IT_HOME=${cluster[0]}:5432 -e LEPIS_IT_DATA_NODES=${cluster[1]}:5432,${cluster[2]}:5432 -e LEPIS_ORACLE_REFERENCE=$ref:5432 -e LEPIS_IT_HOME_REPLICA=$replica:5432 -e LEPIS_GEN_N -e LEPIS_GEN_SEED -e LEPIS_GEN_ONLY -e LEPIS_IT_CHUNKS" \
		goes_on bash "$stack/scripts/dev.sh" cargo test --no-fail-fast -p snout-lepis "$@" -- --test-threads 1 --nocapture
}
# The longest file takes 140 s, and all of them about 850 s together.
within $((300 + 60 * ${#cluster_tests[@]})) "the cluster tests"
cluster_run "${cluster_tests[@]}"
# The operations under write load once more, the tables stored as chunks: a conversion and chunk
# moves meet other races than one heap a node does.
if [ -z "${LEPIS_IT_CHUNKS:-}" ] && [[ " ${cluster_tests[*]} " == *" cluster_ops "* ]]; then
	echo "== the operations under write load, on chunks" >&2
	within 500 "the operations on chunks"
	LEPIS_IT_CHUNKS=128 cluster_run --test cluster_ops
fi
if [ -n "${LEPIS_IT_SKIP_PSQL:-}" ]; then
	ends
fi

# What the checks below connect as and read, here too when LEPIS_IT_ONLY skipped the tests that make it.
"$engine" exec "$pg" psql -U postgres -q -c "do \$\$ begin
	if not exists (select from pg_roles where rolname = 'lepis_app') then
		create role lepis_app login password 'app-pw';
	end if;
end \$\$" >&2

# The router as a process, for psql. A self-signed certificate makes TLS testable.
echo "== psql through the router" >&2
within 2700 "the router's build, and psql through it"
STACK_DEV_ARGS="-d --name $router --network $net -e LEPIS_HOME=$pg:5432 -e LEPIS_HOME_SSLMODE=disable \
-e LEPIS_SERVICE_USER=postgres -e LEPIS_SERVICE_PASSWORD=x -e LEPIS_TLS_CERT=/tmp/lepis.crt \
-e LEPIS_TLS_KEY=/tmp/lepis.key" bash "$stack/scripts/dev.sh" bash -c '
	openssl req -x509 -newkey rsa:2048 -nodes -keyout /tmp/lepis.key -out /tmp/lepis.crt \
		-days 1 -subj /CN=lepis >/dev/null 2>&1
	cargo build -q --release -p snout-lepis && exec /cache/target/release/snout-lepis' >/dev/null
until "$engine" logs "$router" 2>&1 | grep -q "snout-lepis listening"; do
	if ! "$engine" ps -q -f "name=$router" | grep -q .; then
		"$engine" logs "$router" >&2 || true
		echo "the router did not start" >&2
		exit 1
	fi
	sleep 1
done

conn="host=$router port=5432 user=lepis_app password=app-pw dbname=postgres"
psql_q() { "$engine" exec "$pg" psql "$1" -XAtc "$2"; }

fail=0
check() {
	local name="$1" want="$2" got="$3"
	if [ "$got" = "$want" ]; then
		echo "ok    $name" >&2
	else
		echo "FAIL  $name: want [$want] got [$got]" >&2
		fail=1
	fi
}

check "plain" "lepis_app" "$(psql_q "$conn sslmode=disable" 'select current_user')"
check "tls via SSLRequest" "t" "$(psql_q "$conn sslmode=require" 'select true')"
check "direct tls" "t" "$(psql_q "$conn sslmode=require sslnegotiation=direct" 'select true')"
# SCRAM-SHA-256-PLUS. The router's RSA/SHA-256 certificate makes the binding a SHA-256 of it;
# over TLS libpq's default (prefer) already takes PLUS, so "require" proves it was offered and
# the server-end-point data matched.
check "channel binding over tls" "t" \
	"$(psql_q "$conn sslmode=require channel_binding=require" 'select true')"
check "plain scram over tls, plus declined" "t" \
	"$(psql_q "$conn sslmode=require channel_binding=disable" 'select true')"
# Without TLS there is no channel to bind to, PLUS is not offered, and libpq refuses.
check "channel binding without tls refused" "refused" \
	"$(psql_q "$conn sslmode=disable channel_binding=require" 'select true' >/dev/null 2>&1 \
		&& echo connected || echo refused)"
check "channel binding over direct tls" "t" \
	"$(psql_q "$conn sslmode=require sslnegotiation=direct channel_binding=require" 'select true')"
if [ "$major" -ge 18 ]; then
	# libpq 18 asks for 3.2 when told to; the client's cancel key is then 32 bytes.
	got="$("$engine" exec "$pg" psql "$conn sslmode=require max_protocol_version=3.2" -X -c '\conninfo' \
		| grep -i 'protocol version' | grep -o '3\.[0-9]' || true)"
	check "protocol 3.2" "3.2" "$got"
fi

# The real pgJDBC, in the router's default transaction mode (PgjdbcCheck.java says what it checks),
# through a one-node cluster whose catalog distributes nothing, which is pooled like any other.
pgjdbc_version=42.7.4
echo "== pgJDBC ${pgjdbc_version} through a cluster's router" >&2
within 900 "pgJDBC"
"$engine" run -d --name "$jdbc_home" --network "$net" -e POSTGRES_PASSWORD=x \
	-e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 \
	"docker.io/library/postgres:$major" -c password_encryption=scram-sha-256 -c max_prepared_transactions=64 -c max_connections=200 >/dev/null
for _ in 1 2; do
	until "$engine" exec "$jdbc_home" psql -U postgres -Atc 'select 1' >/dev/null 2>&1; do sleep 1; done
	sleep 2
done
cat "$here/../src/catalog.sql" "$here/../src/catalog_2pc.sql" "$here/../src/catalog_jobs.sql" "$here/../src/catalog_cron.sql" \
	| "$engine" exec -i "$jdbc_home" psql -U postgres -q -v ON_ERROR_STOP=1 >/dev/null
"$engine" exec "$jdbc_home" psql -U postgres -q -v ON_ERROR_STOP=1 \
	-c "insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state) values (1, 'n1', '$jdbc_home', 5432, 'postgres', 'disable', 'home', 'active')" \
	-c "create role lepis_app login password 'app-pw'" \
	-c "create table pgjdbc_check (id int primary key, v text)" \
	-c "grant all on pgjdbc_check to lepis_app" \
	-c "select lepis.bump()" >/dev/null
STACK_DEV_ARGS="-d --name $jdbc_router --network $net -e LEPIS_HOME=$jdbc_home:5432 -e LEPIS_HOME_SSLMODE=disable \
-e LEPIS_SERVICE_USER=postgres -e LEPIS_SERVICE_PASSWORD=x" bash "$stack/scripts/dev.sh" bash -c '
	cargo build -q --release -p snout-lepis && exec /cache/target/release/snout-lepis' >/dev/null
until "$engine" logs "$jdbc_router" 2>&1 | grep -q "snout-lepis listening"; do
	if ! "$engine" ps -q -f "name=$jdbc_router" | grep -q .; then
		"$engine" logs "$jdbc_router" >&2 || true
		echo "the cluster's router did not start" >&2
		exit 1
	fi
	sleep 1
done
"$engine" run --rm --network "$net" -v "$here/PgjdbcCheck.java:/check/PgjdbcCheck.java:ro" eclipse-temurin:21-jdk bash -c \
	"curl -fsSL -o /tmp/postgresql.jar https://repo1.maven.org/maven2/org/postgresql/postgresql/${pgjdbc_version}/postgresql-${pgjdbc_version}.jar \
	&& java -cp /tmp/postgresql.jar /check/PgjdbcCheck.java $jdbc_router 5432 lepis_app app-pw postgres" >&2 || fail=1

ends "$fail"
