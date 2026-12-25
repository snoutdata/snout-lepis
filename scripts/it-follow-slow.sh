#!/usr/bin/env bash
# Against real Postgres: a planned switch on servers whose logins take long, with a writer every 15 ms, so
# that some always meet the moment between a fence's read-only and its end of the sessions. No write may be
# told 25006 (`src/fence.rs`). On servers that keep up, tests/follow.rs met that moment only now and then,
# and passed ten times over a fault (2026-12-25).
#
#   bash scripts/it-follow-slow.sh            postgres:19, 3 runs
#   bash scripts/it-follow-slow.sh 17 20      postgres:17, 20 runs
#
# A run that did not meet it says nothing: it does not count, and another takes its place, twice as many in
# all at the most. LEPIS_SLOW_CPUS (0.3) is what each server
# gets; LEPIS_FOLLOW_EXE is a test program built already, run here and not in a container.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
stack="$(cd "$here/.." && pwd)"
engine="${STACK_ENGINE:-docker}"
major="${1:-19}"
runs="${2:-3}"
run="lepis-fs-$$"
net="$run-net"
logs="${LEPIS_SLOW_LOGS:-$(mktemp -d "${TMPDIR:-/tmp}/$run.XXXXXX")}"
mkdir -p "$logs"

. "$here/limits.sh"
cleanup() {
	within_off
	"$engine" rm -fv "$run-a" "$run-b" >/dev/null 2>&1 || true
	"$engine" network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT

if [ -z "${LEPIS_FOLLOW_EXE:-}" ]; then
	# Built first, so the runs' own limits hold no build.
	within 2700 "building the test"
	STACK_DEV_ARGS="--name $run-build" bash "$stack/scripts/dev.sh" cargo test -q -p snout-lepis --test follow --no-run
fi

within 120 "the servers' start"
"$engine" network create "$net" >/dev/null
for n in a b; do
	"$engine" run -d --name "$run-$n" --network "$net" -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=x \
		-e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 \
		"docker.io/library/postgres:$major" -c password_encryption=scram-sha-256 -c max_connections=1000 >/dev/null
done
for n in a b; do
	# Over TCP: the image's first server listens on its socket alone.
	until "$engine" exec -e PGPASSWORD=x "$run-$n" psql -h 127.0.0.1 -U postgres -Atc 'select 1' >/dev/null 2>&1; do sleep 1; done
	"$engine" update --cpus "${LEPIS_SLOW_CPUS:-0.3}" "$run-$n" >/dev/null
done
export LEPIS_FOLLOW_EVERY_MS=15 LEPIS_LOG="${LEPIS_LOG:-lepis::fence=debug,info}"

one() {
	if [ -n "${LEPIS_FOLLOW_EXE:-}" ]; then
		LEPIS_IT_HOME="$("$engine" port "$run-a" 5432 | head -1)" \
			LEPIS_ORACLE_REFERENCE="$("$engine" port "$run-b" 5432 | head -1)" "$LEPIS_FOLLOW_EXE" --nocapture
	else
		STACK_DEV_ARGS="--name $run-test --network $net -e LEPIS_IT_HOME=$run-a:5432 -e LEPIS_ORACLE_REFERENCE=$run-b:5432 -e LEPIS_FOLLOW_EVERY_MS -e LEPIS_LOG" \
			bash "$stack/scripts/dev.sh" cargo test -p snout-lepis --test follow -- --nocapture
	fi
}
failed=0 passed=0 i=0
while [ "$((passed + failed))" -lt "$runs" ] && [ "$i" -lt "$((2 * runs))" ]; do
	i=$((i + 1))
	within 150 "run $i"
	log="$logs/run-$i.log"
	code=0
	one >"$log" 2>&1 || code=$?
	met="$(grep -c 'a write met the fence' "$log" || true)"
	if [ "$code" != 0 ] || ! grep -q '^test result: ok. 1 passed' "$log"; then
		said="FAILED ($code)" failed=$((failed + 1))
	elif [ "$met" = 0 ]; then
		said="does not count"
	else
		said=passed passed=$((passed + 1))
	fi
	echo "run $i: $said; $met writes met the fence, $(grep -c 'code: SqlState(E25006)' "$log" || true) told 25006; $log"
done
if [ "$failed" -gt 0 ] || [ "$passed" -lt "$runs" ]; then
	echo "FAILED on postgres:$major: $failed failed, $passed of $runs passed" >&2
	exit 1
fi
echo "== postgres:$major: $passed runs that met the fence, all right" >&2
