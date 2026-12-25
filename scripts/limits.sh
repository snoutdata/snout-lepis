# Sourced by the test scripts: a run that takes too long fails, and never holds the machine. Two runs of
# it.sh once waited 8 hours for an answer that could not come, with everybody else's tests behind them.
#
#   within <seconds> <what>    from now on this has so long; called again, the clock starts again
#
# Past it, what each server was doing is kept in a folder that is named, every container of the run is
# removed (`$run` begins their names, `$net` is their network when there is one), and the script ends as
# failed, its own cleanup included. `$engine` is docker or podman.

limit_containers() {
	{
		"$engine" ps -aq --filter "name=^/?${run:?}-"
		[ -z "${net:-}" ] || "$engine" ps -aq --filter "network=$net"
	} 2>/dev/null | sort -u
}

limit_evidence() {
	local dir="$1" c name
	for c in $(limit_containers); do
		name="$("$engine" inspect --format '{{.Name}}' "$c" 2>/dev/null | tr -d /)"
		"$engine" logs --timestamps "$c" >"$dir/$name.log" 2>&1
		# Nothing for a container that is no server.
		"$engine" exec "$c" timeout 10 psql -U postgres -X -x \
			-c "select now(), pg_is_in_recovery(), current_setting('synchronous_standby_names') as names" \
			-c "select pid, backend_type, usename, application_name, client_addr, state, wait_event_type, wait_event, backend_start, xact_start, query_start, state_change, left(query, 300) as query from pg_stat_activity where backend_type in ('client backend', 'walsender', 'walreceiver', 'logical replication apply worker') order by backend_start" \
			-c "select pid, locktype, relation::regclass, mode from pg_locks where not granted" \
			-c "select * from pg_prepared_xacts" -c "select * from pg_stat_replication" \
			>"$dir/$name.sql.txt" 2>&1 || true
	done
}

within() {
	local seconds="$1" what="$2"
	within_off
	(
		set +e
		waited=0
		while [ "$waited" -lt "$seconds" ]; do
			sleep 2
			waited=$((waited + 2))
			kill -0 $$ 2>/dev/null || exit 0
		done
		dir="${LEPIS_IT_LOGS:-$(mktemp -d "${TMPDIR:-/tmp}/${run:?}.XXXXXX")}"
		mkdir -p "$dir"
		echo "FAIL  $what: not done after $seconds s; what each server was doing is in $dir" >&2
		limit_evidence "$dir"
		# What the script waits for in a container ends with it; what it waits for elsewhere, by the signal.
		limit_containers | xargs "$engine" rm -fv >/dev/null 2>&1
		kill -TERM $$ 2>/dev/null
	) &
	limit_pid=$!
	# Not one of the jobs a bare `wait` waits for.
	disown "$limit_pid"
}

within_off() {
	[ -z "${limit_pid:-}" ] || kill "$limit_pid" 2>/dev/null || true
	limit_pid=
}
