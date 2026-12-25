#!/usr/bin/env bash
# Against real Postgres: a data node that is a guarded pair, whose guard tells the routers where it is. A
# home, and the data node's primary and its synchronous standby (pg_basebackup -R, streaming as
# `b`); tests/guard_node.rs runs the router, its admin API, a witness and both guards in process,
# kills the primary's postmaster and its guard, and checks that the standby is promoted, its guard
# re-addresses the node in the catalog, and writes go there, with no control plane.
#
# Then a project's own primary and standby, a fresh pair each time, with clients behind the routers that
# follow it (tests/guard_home.rs says what they must be told): a planned switch, the primary killed, the
# primary cut off from its standby and the witness, and its server's network gone without a word.
#
#   bash scripts/it-guard-node.sh                  postgres:19
#   bash scripts/it-guard-node.sh 17               postgres:17
#   bash scripts/it-guard-node.sh 19 switch cut    those alone, of: node switch killed cut silent
#
# The primary's postmaster is not its container's PID 1 (no exec), so the test can kill it as a
# crash would. Everything is named lepis-gn-<pid>-* and removed after, by name.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
stack="$(cd "$here/.." && pwd)"
engine="${STACK_ENGINE:-docker}"
major="${1:-19}"
cases=("${@:2}")
[ "${#cases[@]}" -gt 0 ] || cases=(node switch killed cut silent)
image="docker.io/library/postgres:$major"
run="lepis-gn-$$"
net="$run-net"
home="$run-h"
a="$run-a"
b="$run-b"

. "$here/limits.sh"
cleanup() {
	within_off
	[ -z "${watcher:-}" ] || kill "$watcher" 2>/dev/null || true
	if [ -n "${LEPIS_GN_LOGS:-}" ]; then
		for c in "$a" "$b"; do
			echo "--- $c" >&2
			"$engine" logs "$c" 2>&1 | tail -n "$LEPIS_GN_LOGS" >&2 || true
		done
	fi
	"$engine" rm -fv "$home" "$a" "$b" >/dev/null 2>&1 || true
	"$engine" network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT
# Built first, so the cases' own limits hold no build.
within 2700 "building the tests"
STACK_DEV_ARGS="--name $run-build" bash "$stack/scripts/dev.sh" \
	cargo test -q -p snout-lepis --test guard_node --test guard_home --no-run

# The settings a standby must match or exceed are given to both copies.
settings=(-c password_encryption=scram-sha-256 -c wal_level=replica -c max_wal_senders=10
	-c max_prepared_transactions=64 -c hot_standby=on)
auth=(-e POSTGRES_PASSWORD=x -e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256)

ready() { # container
	for _ in 1 2; do
		until "$engine" exec "$1" psql -U postgres -Atc 'select 1' >/dev/null 2>&1; do
			if ! "$engine" ps -q -f "name=$1" | grep -q .; then
				"$engine" logs "$1" 2>&1 | tail -5 >&2
				echo "$1 did not start" >&2
				exit 1
			fi
			sleep 1
		done
		sleep 2
	done
}

data=/var/lib/postgresql/standby
# A primary and its streaming standby, made anew.
pair() {
	"$engine" rm -fv "$a" "$b" >/dev/null 2>&1 || true
	"$engine" run -d --name "$a" --network "$net" "${auth[@]}" --entrypoint bash "$image" \
		-c "docker-entrypoint.sh postgres ${settings[*]}; echo \"the primary exited \$?\"; sleep infinity" >/dev/null
	ready "$a"
	"$engine" exec "$a" bash -c 'echo "host replication postgres all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
	"$engine" exec "$a" psql -U postgres -Atc 'select pg_reload_conf()' >/dev/null

	"$engine" run -d --name "$b" --network "$net" -e PGPASSWORD=x --entrypoint bash "$image" -c "
		set -e
		mkdir -p $data && chown postgres:postgres $data && chmod 700 $data
		gosu postgres pg_basebackup -h $a -U postgres -D $data -R -X stream -c fast
		echo \"primary_conninfo = 'host=$a user=postgres password=x application_name=b'\" >> $data/postgresql.auto.conf
		exec gosu postgres postgres -D $data ${settings[*]}" >/dev/null
	until [ "$("$engine" exec "$b" psql -U postgres -Atc 'select status from pg_stat_wal_receiver' 2>/dev/null || true)" = streaming ]; do
		if ! "$engine" ps -q -f "name=$b" | grep -q .; then
			"$engine" logs "$b" >&2 || true
			echo "the standby did not start" >&2
			exit 1
		fi
		sleep 1
	done
	echo "== $b streams from $a as b (postgres:$major)" >&2
}

"$engine" network create "$net" >/dev/null
failed=()
for case in "${cases[@]}"; do
	within 400 "the case $case"
	pair
	args="--network $net -e LEPIS_GN_A=$a:5432 -e LEPIS_GN_B=$b:5432 -e LEPIS_LOG"
	if [ "$case" = node ]; then
		"$engine" run -d --name "$home" --network "$net" "${auth[@]}" "$image" "${settings[@]}" >/dev/null
		ready "$home"
		args="$args -e LEPIS_GN_HOME=$home:5432"
	else
		args="$args -e LEPIS_GH_HOW=$case"
	fi
	name=guard_home
	[ "$case" != node ] || name=guard_node
	if [ "$case" = silent ]; then
		# Its address, not its name: a name is gone from the network's DNS with it, and a lookup that fails
		# at once is not what a server without a network looks like.
		args="${args/LEPIS_GN_A=$a:/LEPIS_GN_A=$("$engine" inspect --format "{{(index .NetworkSettings.Networks \"$net\").IPAddress}}" "$a"):}"
		(
			while sleep 0.2; do
				if "$engine" logs "$run-test" 2>&1 | grep -q "the primary's network goes now"; then
					"$engine" network disconnect -f "$net" "$a"
					exit
				fi
			done
		) &
		watcher=$!
	fi
	STACK_DEV_ARGS="--name $run-test $args" bash "$stack/scripts/dev.sh" \
		cargo test -p snout-lepis --test "$name" -- --nocapture || failed+=("$case")
	[ -z "${watcher:-}" ] || kill "$watcher" 2>/dev/null || true
	watcher=
done
if [ "${#failed[@]}" -gt 0 ]; then
	echo "FAILED on postgres:$major: ${failed[*]}" >&2
	exit 1
fi
echo "== postgres:$major: ${cases[*]}, all right" >&2
