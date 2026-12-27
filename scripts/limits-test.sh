#!/usr/bin/env bash
# limits-test.sh [limits.sh]: the proofs of `limited` in limits.sh, on this machine, no container.
#   1. a program that grows past LIMIT_MEM_MB is stopped, and says so in its log
#   2. a program whose script is stopped (TERM, HUP) does not outlive it, nor what it started
#   3. a program whose script meets its time limit (`within`) does not outlive it
#   4. the program's exit is the one `limited` returns
# With a limits.sh that has no `limited`, the program runs as the scripts ran it before, in the
# script's foreground, and the cases are red. Everything a case starts is stopped at its end.
set -u
here="$(cd "$(dirname "$0")" && pwd)"
lib="${1:-$here/limits.sh}"
work="$(mktemp -d "${TMPDIR:-/tmp}/limits-test.XXXXXX")"
fails=0
ok() { echo "ok    $1"; }
bad() { echo "FAIL  $1"; fails=$((fails + 1)); }
alive() { [ -s "$1" ] && kill -0 "$(cat "$1")" 2>/dev/null; }
tidy() { for f in "$work"/*.pid; do [ -s "$f" ] && kill -KILL "$(cat "$f")" 2>/dev/null; done; return 0; }
trap 'tidy; rm -rf "$work"' EXIT

# A script that runs one program the way a test script does: by `limited` if the library has it.
cat >"$work/runner.sh" <<'EOF'
#!/usr/bin/env bash
lib=$1 log=$2; shift 2
run=limits-test-$$ engine=docker LEPIS_IT_LOGS=$(dirname "$log")/late-$$
. "$lib"
[ -z "${WITHIN:-}" ] || within "$WITHIN" "the program"
if declare -F limited >/dev/null; then limited "$log" "$@"; else "$@" >"$log" 2>&1; fi
EOF

# A program that writes its pid, starts a child that writes its own, and sleeps.
sleeper='echo $$ > "$0"; sleep 300 & echo $! > "$1"; wait'

# 1. It grows 50 MB every half second, to 1 GB; the limit is 200 MB.
cat >"$work/grow.py" <<'EOF'
import os, sys, time
open(sys.argv[1], "w").write(str(os.getpid()))
held = []
for _ in range(20):
    held.append(bytearray(50 * 1024 * 1024))
    time.sleep(0.5)
print("grew to 1 GB")
EOF
LIMIT_MEM_MB=200 bash "$work/runner.sh" "$lib" "$work/grow.log" python3 -I "$work/grow.py" "$work/grow.pid"
r=$?
if grep -q "^FAIL  memory" "$work/grow.log" && ! alive "$work/grow.pid" && [ "$r" -ne 0 ]; then
	ok "a program past 200 MB is stopped (exit $r): $(grep '^FAIL  memory' "$work/grow.log" | head -1)"
else
	bad "a program past 200 MB was not stopped (exit $r): $(tail -1 "$work/grow.log")"
fi
tidy

# 2. The script is stopped; the program and its child go with it.
for sig in TERM HUP; do
	bash "$work/runner.sh" "$lib" "$work/s.log" bash -c "$sleeper" "$work/s-$sig.pid" "$work/s-$sig-child.pid" &
	script=$!
	for _ in $(seq 1 50); do [ -s "$work/s-$sig-child.pid" ] && break; sleep 0.1; done
	kill -"$sig" "$script"
	wait "$script" 2>/dev/null
	sleep 5
	if alive "$work/s-$sig.pid" || alive "$work/s-$sig-child.pid"; then
		bad "after $sig to its script, the program or its child still runs"
	else
		ok "after $sig to its script, the program and its child are gone"
	fi
	tidy
done

# 3. The script's time limit (3 s) ends it; the program goes too.
WITHIN=3 bash "$work/runner.sh" "$lib" "$work/t.log" bash -c "$sleeper" "$work/t.pid" "$work/t-child.pid" 2>/dev/null &
sleep 9
if alive "$work/t.pid" || alive "$work/t-child.pid"; then
	bad "after the time limit, the program or its child still runs"
else
	ok "after the time limit, the program and its child are gone"
fi
tidy

# 4. The exit is the program's.
bash "$work/runner.sh" "$lib" "$work/e.log" bash -c 'exit 7'
r=$?
[ "$r" -eq 7 ] && ok "the program's exit (7) is returned" || bad "the exit returned is $r, not 7"

[ "$fails" -eq 0 ] && echo "limits-test: all passed" || echo "limits-test: $fails failed"
[ "$fails" -eq 0 ]
