#!/usr/bin/env bash
# L8's physical move (Phase 6) against real Postgres: a primary, and a streaming
# standby of it made with pg_basebackup, then tests/physical.rs moves half a keyspace onto the
# standby by promoting it, under a write load through Lepis. It runs twice: chunked tables, then heap.
#
#   bash scripts/it-physical.sh          postgres:19
#   bash scripts/it-physical.sh 17       postgres:17
#
# In SnoutData Cloud the standby is a pod restored from the source's pgBackRest stanza in S3
# (packages/snoutpod, `restoreStandby`); how it was made is not what this tests. Everything it
# starts is named for this run (lepis-phys-<pid>-*) and removed after, by name.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
stack="$(cd "$here/.." && pwd)"
engine="${STACK_ENGINE:-docker}"
major="${1:-19}"
# Both kinds of table, each on its own primary and standby: a promotion can happen once.
if [ -z "${LEPIS_PHYS_MODE:-}" ]; then
	LEPIS_PHYS_MODE=chunks bash "${BASH_SOURCE[0]}" "$major"
	LEPIS_PHYS_MODE=heap exec bash "${BASH_SOURCE[0]}" "$major"
fi
run="lepis-phys-$$"
net="$run-net"
primary="$run-p"
standby="$run-s"
replica="$run-r"

. "$here/limits.sh"
cleanup() {
	within_off
	if [ -n "${LEPIS_PHYS_LOGS:-}" ]; then
		"$engine" logs "$standby" 2>&1 | tail -n "$LEPIS_PHYS_LOGS" >&2 || true
	fi
	"$engine" rm -fv "$primary" "$standby" "$replica" >/dev/null 2>&1 || true
	"$engine" network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT
# The build of the tests included.
within 3600 "this run"

# The settings a standby must match or exceed are passed to both.
settings=(-c password_encryption=scram-sha-256 -c wal_level=logical -c max_prepared_transactions=64
	-c max_wal_senders=10 -c max_replication_slots=10 -c hot_standby=on)

"$engine" network create "$net" >/dev/null
"$engine" run -d --name "$primary" --network "$net" -e POSTGRES_PASSWORD=x \
	-e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 \
	"docker.io/library/postgres:$major" "${settings[@]}" >/dev/null
for _ in 1 2; do
	until "$engine" exec "$primary" psql -U postgres -Atc 'select 1' >/dev/null 2>&1; do
		if ! "$engine" ps -q -f "name=$primary" | grep -q .; then
			"$engine" logs "$primary" 2>&1 | tail -5 >&2
			echo "the primary did not start" >&2
			exit 1
		fi
		sleep 1
	done
	sleep 2
done
# The image's pg_hba lets every host log in to every DATABASE; replication is not a database,
# so the standby needs its own line (the pod image's snoutpod-hba has the same one for its admin).
"$engine" exec "$primary" bash -c 'echo "host replication postgres all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
"$engine" exec "$primary" psql -U postgres -Atc 'select pg_reload_conf()' >/dev/null

# The standby: a base backup of the primary, streaming from it (-R writes primary_conninfo and
# standby.signal), started with the same settings. Through its own slot and with feedback, and a
# dbname in its conninfo, so the test can sync the primary's failover slots to it (17 and later).
# It carries a synchronized_standby_slots naming a slot it will not have once promoted, as a copy
# of a primary with one does: the move clears it.
data=/var/lib/postgresql/standby
"$engine" run -d --name "$standby" --network "$net" -e PGPASSWORD=x --entrypoint bash \
	"docker.io/library/postgres:$major" -c "
	set -e
	mkdir -p $data && chown postgres:postgres $data && chmod 700 $data
	gosu postgres pg_basebackup -d 'host=$primary user=postgres dbname=postgres' -C -S lepis_phys_sb \
		-D $data -R -X stream -c fast
	if [ $major -ge 17 ]; then echo \"synchronized_standby_slots = 'lepis_phys_sb'\" >> $data/postgresql.auto.conf; fi
	exec gosu postgres postgres -D $data ${settings[*]} -c hot_standby_feedback=on" >/dev/null
until [ "$("$engine" exec "$standby" psql -U postgres -h 127.0.0.1 -Atc 'select pg_is_in_recovery()' 2>/dev/null || true)" = "t" ]; do
	if ! "$engine" ps -q -f "name=$standby" | grep -q .; then
		"$engine" logs "$standby" >&2 || true
		echo "the standby did not start" >&2
		exit 1
	fi
	sleep 1
done
echo "== $standby is streaming from $primary (postgres:$major)" >&2

# The standby's REPLICA (L16): a cascading standby of the standby, which follows it onto its new
# timeline when the split promotes it, so it is a replica of node 2 by the time the test fails
# node 2 over to it. The standby needs the same replication line its primary has. The copy carries
# the standby's primary_slot_name (a slot on the primary, not on the standby): cleared.
"$engine" exec "$standby" bash -c 'echo "host replication postgres all scram-sha-256" >> /var/lib/postgresql/standby/pg_hba.conf'
"$engine" exec "$standby" psql -U postgres -h 127.0.0.1 -Atc 'select pg_reload_conf()' >/dev/null
rdata=/var/lib/postgresql/replica
"$engine" run -d --name "$replica" --network "$net" -e PGPASSWORD=x --entrypoint bash \
	"docker.io/library/postgres:$major" -c "
	set -e
	mkdir -p $rdata && chown postgres:postgres $rdata && chmod 700 $rdata
	gosu postgres pg_basebackup -h $standby -U postgres -D $rdata -R -X stream -c fast
	exec gosu postgres postgres -D $rdata ${settings[*]} -c primary_slot_name=" >/dev/null
until [ "$("$engine" exec "$replica" psql -U postgres -h 127.0.0.1 -Atc 'select pg_is_in_recovery()' 2>/dev/null || true)" = "t" ]; do
	if ! "$engine" ps -q -f "name=$replica" | grep -q .; then
		"$engine" logs "$replica" >&2 || true
		echo "the replica did not start" >&2
		exit 1
	fi
	sleep 1
done
echo "== $replica is streaming from $standby" >&2

heap_arg=""
if [ "$LEPIS_PHYS_MODE" = heap ]; then
	heap_arg="-e LEPIS_PHYS_HEAP=1"
fi
STACK_DEV_ARGS="--network $net -e LEPIS_PHYS_PRIMARY=$primary:5432 -e LEPIS_PHYS_STANDBY=$standby:5432 -e LEPIS_PHYS_REPLICA=$replica:5432 $heap_arg" \
	bash "$stack/scripts/dev.sh" cargo test -p snout-lepis --test physical -- --nocapture
