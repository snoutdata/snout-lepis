#!/usr/bin/env bash
# What an app sees after it takes a column, a CHECK or a NOT NULL away from a split table, beside a plain
# table on the same Postgres: both have to answer alike. Two servers and one router, about a minute.
#
#   bash scripts/it-drop-column.sh <image>                      postgres:19
#   bash scripts/it-drop-column.sh <image> <image before it>    also: tables split and changed under the
#                                                                     one before, and the router replaced
#
# PG=17|18|19 is the servers' version.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
image=${1:?an image of the router} before=${2:-}
engine="${STACK_ENGINE:-docker}" pg=docker.io/library/postgres:${PG:-19}
run=lepis-dc-$$ net=lepis-dc-$$-net work=$(mktemp -d "${TMPDIR:-/tmp}/lepis-dc.XXXXXX") token=$(openssl rand -hex 20) bad=0
ended=no
# Stopped on its way, by a time limit or a failed step, is no answer and never exit 0.
finish() {
	local e=$?
	if [ $ended = no ]; then
		# What it was at: the last jobs with their times, and the router's log.
		"$engine" logs $run-r > "$work/router.log" 2>&1
		"$engine" exec $run-h psql -X -q -At -U postgres -d app -c "select 'job ' || id || ' ' || op || ' ' || state || ' ' || round(extract(epoch from coalesce(finished_at, now()) - created_at)::numeric, 1) || ' s' || coalesce(' ' || left(error, 160), '') from lepis.job order by id desc limit 6" 2>&1
		echo "the router's log: $work/router.log"
	fi
	"$engine" rm -fv $run-h $run-l $run-r >/dev/null 2>&1; "$engine" network rm $net >/dev/null 2>&1
	[ $ended = yes ] || { echo "NO ANSWER: stopped before its end, after $SECONDS s"; [ $e != 0 ] || e=3; }
	exit $e
}
trap finish EXIT
trap 'exit 3' ALRM TERM INT
"$engine" network create $net >/dev/null
for n in h l; do
	"$engine" run -d --memory 4g --name $run-$n --network $net -e POSTGRES_PASSWORD=x -e POSTGRES_DB=app $pg -c wal_level=logical \
		-c max_prepared_transactions=64 -c max_wal_senders=60 -c max_replication_slots=60 -c max_worker_processes=40 >/dev/null
done
on() { local n=$1; shift; "$engine" exec -i $run-$n psql -X -q -At -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -d app "$@"; }
for n in h l; do
	up=no
	for _ in $(seq 1 120); do on $n -c 'select 1' >/dev/null 2>&1 && { up=yes; break; }; sleep 0.5; done
	[ $up = yes ] || { echo "NO ANSWER: a Postgres did not start"; exit 3; }
	on $n -c "create role lepis login superuser password 'svc'"
done
on h -c "create role app login password 'app'" -c "grant create on schema public to app"
for f in catalog.sql catalog_2pc.sql catalog_jobs.sql; do on h -f - < "$here/../src/$f" >/dev/null 2>&1; done
on h -c "insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state, server_version_num, labels)
	select 1, 'home', '$run-h', 5432, 'app', 'disable', 'home', 'active', current_setting('server_version_num')::int,
		jsonb_build_object('peer_host', '$run-h') where not exists (select from lepis.node where kind = 'home')"
mkdir "$work/certs"
"$engine" run --rm --memory 512m -v "$work/certs:/certs" --entrypoint bash $pg -c 'openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
	-nodes -days 2 -subj /CN=lepis -addext subjectAltName=DNS:localhost,IP:127.0.0.1 -keyout /certs/k -out /certs/c 2>/dev/null; chmod 644 /certs/k /certs/c'

router() { # <image>
	"$engine" rm -fv $run-r >/dev/null 2>&1 || true
	"$engine" run -d --memory 2g --name $run-r --network $net -p 127.0.0.1::7432 -v "$work/certs:/certs:ro" -e LEPIS_HOME=$run-h:5432 \
		-e LEPIS_HOME_SSLMODE=disable -e LEPIS_SERVICE_USER=lepis -e LEPIS_SERVICE_PASSWORD=svc -e LEPIS_SERVICE_DATABASE=app \
		-e LEPIS_TLS_CERT=/certs/c -e LEPIS_TLS_KEY=/certs/k -e LEPIS_ADMIN_ADDR=0.0.0.0:7432 -e LEPIS_ADMIN_TOKEN=$token -e NO_COLOR=1 "$1" >/dev/null
	for _ in $(seq 1 120); do "$engine" logs $run-r 2>&1 | grep -q "runs the cluster's jobs" && break; sleep 0.5; done
	port=$("$engine" port $run-r 7432/tcp | sed 's/.*://')
}
adm() { curl -sk --max-time 30 -H "Authorization: Bearer $token" -H 'content-type: application/json' "https://127.0.0.1:$port$1" ${2:+-d "$2"}; }
app() { "$engine" exec -i -e PGPASSWORD=app $run-h psql -X -q -At -v ON_ERROR_STOP=1 -v VERBOSITY=terse "host=$run-r user=app dbname=app sslmode=require" "$@" 2>&1; }
job() { # <json>: the job's state in the end, at most 40 s
	local a id s=""
	a=$(adm /v1/jobs "$1")
	id=$(python3 -c 'import json, sys; print(json.loads(sys.argv[1]).get("job") or "")' "$a" 2>/dev/null || true)
	[ -n "$id" ] || { echo "refused: ${a:0:300}"; return 0; }
	for _ in $(seq 1 160); do s=$(on h -c "select state || coalesce(' ' || error, '') from lepis.job where id = $id"); [[ $s =~ ^(done|failed) ]] && break; sleep 0.25; done
	echo "$s"
}
must() { local s; s=$(job "$1"); [ "$s" = done ] || { echo "NO ANSWER: $1: $s"; exit 3; }; }
is() { # <what> <a plain table's> <the split table's>
	if [ "$3" = "$2" ]; then echo "   ok   $1: $3"; else bad=1; echo "   RED  $1: $3   (a plain table: $2)"; fi
}
change() { app "$@" | grep -v '^NOTICE:  merging definition' || true; }
says() { # <what> <the words that have to be in the answer> <the answer>
	local heard; heard=$(grep -v '^NOTICE:' <<<"$3" || true)
	if [[ $heard == *"$2"* ]]; then echo "   ok   $1: ${heard:0:160}"; else bad=1; echo "   RED  $1: ${heard:-it went through}   (wanted: $2)"; fi
}
saves() { local ok=0 i; for i in $(seq "$2" $(($2 + 9))); do app -c "insert into public.$1 (id, $3) values ($i, $4)" >/dev/null && ok=$((ok + 1)); done; echo $ok; }
split() { # <table>, half of it on the second server
	for n in $1 plain_$1; do
		change -c "create table public.$n (id bigint primary key, note text, must text not null, opt text not null default 'o', gone text, c int default 1 constraint c_pos check (c > 0))" \
			-c "insert into public.$n select g, 'old', 'm', 'o', 'g' from generate_series(1, 200) g"
	done
	must "{\"op\":\"keyspace.create\",\"name\":\"k_$1\",\"key_type\":\"bigint\",\"ranges\":1,\"nodes\":[1]}"
	must "{\"op\":\"table.distribute\",\"table\":\"public.$1\",\"column\":\"id\",\"keyspace\":\"k_$1\"}"
	must "{\"op\":\"rebalance\",\"keyspace\":\"k_$1\",\"nodes\":[1,$L]}"
}
checks() { # <table>
	local n t=$1 a b
	for n in $t plain_$t; do change -c "alter table public.$n drop column note" -c "alter table public.$n add column note text"; done
	is "a column dropped and added again: rows with the old value" "$(app -c "select count(*) from public.plain_$t where note = 'old'")" "$(app -c "select count(*) from public.$t where note = 'old'")"
	for n in $t plain_$t; do change -c "alter table public.$n drop column must"; done
	a=$(saves $t 1001 c 1) b=$(saves plain_$t 1001 c 1); is "a NOT NULL column dropped: of 10 new rows saved" "$b" "$a"
	for n in $t plain_$t; do change -c "alter table public.$n drop constraint c_pos" -c "alter table public.$n alter column opt drop not null"; done
	a=$(saves $t 2001 c -1) b=$(saves plain_$t 2001 c -1); is "a CHECK dropped: of 10 rows it forbade saved" "$b" "$a"
	a=$(saves $t 3001 opt null) b=$(saves plain_$t 3001 opt null); is "a NOT NULL dropped: of 10 rows without a value saved" "$b" "$a"
	is "rows in the end" "$(app -c "select count(*) from public.plain_$t")" "$(app -c "select count(*) from public.$t")"
	local lo; lo=$(on h -c "select lo::text from lepis.range where keyspace = 'k_$t' and node_id = $L limit 1")
	a=$(job "{\"op\":\"range.move\",\"keyspace\":\"k_$t\",\"range\":\"$lo\",\"to\":1}")
	is "its rows go back to one server" done "$a"
}

router "${before:-$image}"
must "{\"op\":\"node.add\",\"name\":\"l\",\"host\":\"$run-l\",\"port\":5432,\"dbname\":\"app\",\"sslmode\":\"disable\"}"
L=$(on h -c "select id from lepis.node where name = 'l'")
if [ -n "$before" ]; then
	echo "== split under the version before; one table lost a column there, then the router was replaced"
	split kept; split lost
	change -c "alter table public.lost drop column gone"
	router "$image"
	pieces=$(for n in h l; do on $n -c "select count(*) from pg_inherits i join pg_attribute a on a.attrelid = i.inhrelid and a.attname = 'gone' and not a.attisdropped where i.inhparent = 'public.lost'::regclass"; done | paste -sd+ - | bc)
	left=""
	# One server is told after the other: until all of it is there, at most a minute.
	for _ in $(seq 1 120); do
		left=$(adm /v1/status | python3 -c 'import json, sys; print("\n".join("%s|%s" % (x["node"], x["command"]) for x in json.load(sys.stdin).get("chunk_left") or []))')
		[ "$(grep -c . <<<"$left" || true)" = "$pieces" ] && break; sleep 0.5
	done
	is "what the old version left behind is told, by piece" "$pieces" "$(grep -c . <<<"$left" || true)"
	# Added again under its name, the old values would be back: refused, whole, and with the way out in it.
	says "that column added again" "had a column gone before" "$(app -c "alter table public.lost add column gone text" || true)"
	says "the same with IF NOT EXISTS, beside a new one" "had a column gone before" "$(app -c "alter table public.lost add column other int, add column if not exists gone text" || true)"
	says "another column under that name" "already exists" "$(app -c "alter table public.lost rename column note to gone" || true)"
	is "columns of the table on both servers after the three" "$(on h -c "select 2 * (count(*) - 1) from pg_attribute where attrelid = 'public.plain_lost'::regclass and attnum > 0 and not attisdropped")" \
		"$(for n in h l; do on $n -c "select count(*) from pg_attribute where attrelid = 'public.lost'::regclass and attnum > 0 and not attisdropped"; done | paste -sd+ - | bc)"
	is "the refusal names a statement for each piece, with its schema" "$(on l -c "select count(*) from pg_attribute a join pg_inherits i on i.inhrelid = a.attrelid where i.inhparent = 'public.lost'::regclass and attname = 'gone'")" \
		"$(app -c "alter table public.lost add column gone text" | grep '^ERROR:' | grep -o 'alter table public.lost_c[0-9]* drop column gone' | grep -c . || true)"
	# Each command as it is told, on the server it is told for.
	while IFS='|' read -r -u 3 node command; do [ -z "$command" ] || on "$([ "$node" = 1 ] && echo h || echo l)" -c "$command"; done 3<<<"$left"
	is "after the told commands, pieces that still have it" 0 "$(for n in h l; do on $n -c "select count(*) from pg_inherits i join pg_attribute a on a.attrelid = i.inhrelid and a.attname = 'gone' and not a.attisdropped where i.inhparent = 'public.lost'::regclass"; done | paste -sd+ - | bc)"
	for n in lost plain_lost; do [ $n = lost ] || change -c "alter table public.$n drop column gone"; change -c "alter table public.$n add column gone text"; done
	is "after the told commands that column can be added, and is empty" "$(app -c "select count(gone) from public.plain_lost")" "$(app -c "select count(gone) from public.lost")"
	checks kept
	checks lost
fi
echo "== split under this version"
split fresh
checks fresh
echo "== a table with no row on the second server"
change -c "create table public.near (id bigint primary key, note text)" -c "insert into public.near select g, 'x' from generate_series(1, 200) g"
must '{"op":"keyspace.create","name":"k_near","key_type":"bigint","ranges":1,"nodes":[1]}'
must '{"op":"table.distribute","table":"public.near","column":"id","keyspace":"k_near"}'
says "a change of it" "The server l has no rows of public.near yet" "$(app -c "alter table public.near drop column note" || true)"
is "a change that asks IF EXISTS goes through, as before" "" "$(app -c "alter table if exists public.near add column a int" | grep -v '^NOTICE:' || true)"
must "{\"op\":\"rebalance\",\"keyspace\":\"k_near\",\"nodes\":[1,$L]}"
is "with rows there the change goes through" "" "$(app -c "alter table public.near drop column note" || true)"
"$engine" logs $run-r > "$work/router.log" 2>&1
ended=yes
[ $bad = 0 ] && echo "it-drop-column on ${PG:-19}: like a plain table" || echo "it-drop-column on ${PG:-19}: RED (the router's log: $work/router.log)"
exit $bad
