#!/usr/bin/env bash
# A physical split onto a node made as a standby of the home, into a cluster that already has two
# nodes, so the home has the data API's notice triggers (`catalog_notices.sql`) and the standby
# carries them: tests/physical_notices.rs. A home, a data node, and two streaming standbys of the
# home made with pg_basebackup (one for each physical split: a promotion happens once).
#
#   bash scripts/it-physical-notices.sh          postgres:19
#   bash scripts/it-physical-notices.sh 18       postgres:18
#
# Everything it starts is named for this run (lepis-pn-<pid>-*) and removed after, by name.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
stack="$(cd "$here/.." && pwd)"
engine="${STACK_ENGINE:-docker}"
major="${1:-19}"
run="lepis-pn-$$"
net="$run-net"
home="$run-h"
data="$run-d"
standbys=("$run-s1" "$run-s2")

. "$here/limits.sh"
cleanup() {
	within_off
	if [ -n "${LEPIS_PN_LOGS:-}" ]; then
		for c in "${standbys[@]}"; do
			echo "--- $c" >&2
			"$engine" logs "$c" 2>&1 | tail -n "$LEPIS_PN_LOGS" >&2 || true
		done
	fi
	"$engine" rm -fv "$home" "$data" "${standbys[@]}" >/dev/null 2>&1 || true
	"$engine" network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT
# The build of the tests included.
within 3600 "this run"

settings=(-c password_encryption=scram-sha-256 -c wal_level=logical -c max_prepared_transactions=64
	-c max_wal_senders=10 -c max_replication_slots=10 -c hot_standby=on)

"$engine" network create "$net" >/dev/null
for c in "$home" "$data"; do
	"$engine" run -d --name "$c" --network "$net" -e POSTGRES_PASSWORD=x \
		-e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 \
		"docker.io/library/postgres:$major" "${settings[@]}" >/dev/null
done
for c in "$home" "$data"; do
	# The image restarts the server once after its init: up twice.
	for _ in 1 2; do
		until "$engine" exec "$c" psql -U postgres -Atc 'select 1' >/dev/null 2>&1; do
			if ! "$engine" ps -q -f "name=$c" | grep -q .; then
				"$engine" logs "$c" 2>&1 | tail -5 >&2
				echo "$c did not start" >&2
				exit 1
			fi
			sleep 1
		done
		sleep 2
	done
done
"$engine" exec "$home" bash -c 'echo "host replication postgres all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
"$engine" exec "$home" psql -U postgres -Atc 'select pg_reload_conf()' >/dev/null

i=0
for s in "${standbys[@]}"; do
	i=$((i + 1))
	sdata=/var/lib/postgresql/standby
	"$engine" run -d --name "$s" --network "$net" -e PGPASSWORD=x --entrypoint bash \
		"docker.io/library/postgres:$major" -c "
		set -e
		mkdir -p $sdata && chown postgres:postgres $sdata && chmod 700 $sdata
		gosu postgres pg_basebackup -d 'host=$home user=postgres dbname=postgres' -C -S lepis_pn_s$i \
			-D $sdata -R -X stream -c fast
		exec gosu postgres postgres -D $sdata ${settings[*]} -c hot_standby_feedback=on" >/dev/null
	until [ "$("$engine" exec "$s" psql -U postgres -h 127.0.0.1 -Atc 'select pg_is_in_recovery()' 2>/dev/null || true)" = "t" ]; do
		if ! "$engine" ps -q -f "name=$s" | grep -q .; then
			"$engine" logs "$s" >&2 || true
			echo "$s did not start" >&2
			exit 1
		fi
		sleep 1
	done
	echo "== $s is streaming from $home (postgres:$major)" >&2
done

STACK_DEV_ARGS="--network $net -e LEPIS_PN_HOME=$home:5432 -e LEPIS_PN_DATA=$data:5432 -e LEPIS_PN_STANDBY=${standbys[0]}:5432 -e LEPIS_PN_STANDBY2=${standbys[1]}:5432" \
	bash "$stack/scripts/dev.sh" cargo test -p snout-lepis --test physical_notices -- --nocapture
