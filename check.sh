#!/usr/bin/env bash
set -Eeuo pipefail
export LC_ALL=C
root=$(cd "$(dirname "$0")/.." && pwd)
port=${1:-5000}
tmp=$(mktemp -d)
trace=${TRACE_FILE:-}
if [[ -n $trace ]]; then
    trace=$(realpath -m "$trace")
fi
cd "$tmp"
server_pid=
worker_pid=
row=1

cleanup() {
    local rc=$?
    trap - EXIT
    if [[ -n $worker_pid ]]; then kill -TERM "$worker_pid" 2>/dev/null || true; fi
    if [[ -n $server_pid ]]; then kill -TERM "$server_pid" 2>/dev/null || true; fi
    wait || true
    if ((rc)); then
        echo "FAIL row $row" >&2
        for log in server.log worker.log; do
            if [[ -f $log ]]; then tail -n 35 "$log" >&2; fi
        done
    fi
    cd /
    rm -rf -- "$tmp"
    exit "$rc"
}
trap cleanup EXIT

client() { "$root/client" 127.0.0.1 "$port" "$@"; }
pass() { printf 'PASS row %s\n' "$row"; row=$((row+1)); }
eq() {
    if [[ $1 != "$2" ]]; then
        printf 'expected <%s>, got <%s>\n' "$2" "$1" >&2
        return 1
    fi
}
wait_log() {
    for ((n=0; n<40; n++)); do
        if grep -Fq "$1" "$2"; then return; fi
        sleep .05
    done
    echo "missing log line: $1" >&2
    return 1
}
start_server() {
    : >server.log
    "$root/server" "$port" >server.log 2>&1 &
    server_pid=$!
    wait_log "server: listening on port $port" server.log
}
start_worker() {
    : >worker.log
    "$root/worker" 127.0.0.1 "$port" "${1:-1}" >worker.log 2>&1 &
    worker_pid=$!
    wait_log "worker: connected to 127.0.0.1:$port, K=${1:-1}" worker.log
    wait_log "server: worker connected K=${1:-1}" server.log
}
wait_state() {
    local job=$1 expected=$2 seconds=$3 end=$((SECONDS+$3)) actual=
    while ((SECONDS <= end)); do
        actual=$(client status "$job")
        if [[ $actual == "$job $expected" ]]; then return; fi
        sleep .05
    done
    eq "$actual" "$job $expected"
}
stop_process() {
    local pid=$1
    kill -TERM "$pid" 2>/dev/null || true
    for ((n=0; n<40; n++)); do
        if ! kill -0 "$pid" 2>/dev/null; then
            wait "$pid"
            return
        fi
        sleep .05
    done
    echo "PID $pid did not exit within two seconds" >&2
    return 1
}
owned_sleep_count() {
    local seconds=$1 pgid count=0
    while IFS= read -r pgid; do
        [[ -n $pgid ]] || continue
        count=$((count+$(ps -eo pgid=,args= | awk -v group="$pgid" -v sec="$seconds" \
            '$1==group && $2=="sleep" && $3==sec && NF==3 {n++} END{print n+0}')))
    done < <(ps -eo ppid=,pgid= | awk -v worker="$worker_pid" '$1==worker {print $2}' | sort -u)
    echo "$count"
}
fd_count() { find "/proc/$1/fd" -mindepth 1 -maxdepth 1 | wc -l; }
no_sleep() {
    if pgrep -xf "sleep $1"; then
        echo "sleep $1 still exists" >&2
        return 1
    fi
}

for name in server worker client; do test -x "$root/$name"; done
start_server
start_worker 1
pass

a=$(client submit "echo hello" 10)
[[ $a =~ ^T[0-9]+-[0-9]+$ ]]
wait_state "$a" "DONE 0" 2
eq "$(client fetch "$a")" hello
pass

b=$(client submit "exit 3" 10)
c=$(client submit "ls /nonexistent" 10)
wait_state "$b" "DONE 3" 2
wait_state "$c" "DONE 2" 2
client fetch "$b" >empty
test ! -s empty
client fetch "$c" | grep -F "No such file" >/dev/null
pass

a=$(client submit "sleep 100" 2)
wait_state "$a" "KILLED TIMEOUT" 4
no_sleep 100
pass

a=$(client submit "sleep 30" 60)
wait_state "$a" RUNNING 2
eq "$(client cancel "$a")" "$a CANCELLED"
eq "$(client status "$a")" "$a CANCELLED"
no_sleep 30
pass

ids=()
for ((i=0; i<3; i++)); do ids+=("$(client submit "sleep 3" 10)"); done
end=$((SECONDS+12))
while :; do
    [[ $(owned_sleep_count 3) -le 1 ]]
    done_count=0
    for id in "${ids[@]}"; do
        if [[ $(client status "$id") == "$id DONE 0" ]]; then
            done_count=$((done_count+1))
        fi
    done
    if ((done_count == 3)); then break; fi
    ((SECONDS <= end))
    sleep .5
done
pass

pids=()
begun=$SECONDS
for ((i=0; i<8; i++)); do
    client submit "sleep 2" 10 >"load.$i" &
    pids+=("$!")
done
for pid in "${pids[@]}"; do wait "$pid"; done
((SECONDS-begun <= 2))
[[ $(sort -u load.* | wc -l) -eq 8 ]]
for file in load.*; do wait_state "$(cat "$file")" "DONE 0" "$((25+begun-SECONDS))"; done
pass

exec 9<>"/dev/tcp/127.0.0.1/$port"
begun=$SECONDS
a=$(client submit "echo x" 10)
((SECONDS-begun <= 2))
exec 9>&-
wait_state "$a" "DONE 0" 2
pass

rc=0
unknown=$(client status "${a%-*}-99999") || rc=$?
eq "$rc" 2
eq "$unknown" "${a%-*}-99999 UNKNOWN"
pass

if ps -o stat= --ppid "$worker_pid" | grep -q '^Z'; then exit 1; fi
pass

sleep .1
before_s=$(fd_count "$server_pid")
before_w=$(fd_count "$worker_pid")
for ((i=0; i<100; i++)); do
    a=$(client submit "echo leak-check" 10)
    wait_state "$a" "DONE 0" 3
    eq "$(client fetch "$a")" leak-check
done
sleep .1
eq "$(fd_count "$server_pid")" "$before_s"
eq "$(fd_count "$worker_pid")" "$before_w"
pass

a=$(client submit "sleep 30" 60)
wait_state "$a" RUNNING 2
stop_process "$worker_pid"
worker_pid=
wait_state "$a" "KILLED SIGNAL 9" 2
no_sleep 30
stop_process "$server_pid"
server_pid=
start_server
stop_process "$server_pid"
server_pid=
pass

rm -f jobs.log
start_server
start_worker 1
a=$(client submit "echo a" 10)
sleep 2
b=$(client submit "sleep 4" 20)
c=$(client submit "echo c" 10)
sleep 1
eq "$(client status "$b")" "$b RUNNING"
eq "$(client status "$c")" "$c QUEUED"
kill -KILL "$server_pid"
wait "$server_pid" 2>/dev/null || true
server_pid=
stop_process "$worker_pid"
worker_pid=
# Simulate an incomplete final write after the latest complete record.
printf 'STATE %s DONE 9' "$c" >>jobs.log
start_server
eq "$(client status "$a")" "$a DONE 0"
eq "$(client status "$b")" "$b QUEUED"
eq "$(client status "$c")" "$c QUEUED"
rc=0
client fetch "$c" >fetch.stdout 2>fetch.stderr || rc=$?
eq "$rc" 1
test ! -s fetch.stdout
eq "$(cat fetch.stderr)" "$c NOT FINISHED"
rc=0
cancel_reply=$(client cancel "$a") || rc=$?
eq "$rc" 1
eq "$cancel_reply" "$a ALREADY FINISHED"
start_worker 1
sleep 12
for id in "$a" "$b" "$c"; do eq "$(client status "$id")" "$id DONE 0"; done
eq "$(client fetch "$a")" a
eq "$(client fetch "$c")" c
d=$(client submit "echo d" 10)
eq "$d" "${c%-*}-$(( ${c##*-} + 1 ))"
pass

# Verify a binary fetch and both parts of the scheduling policy.
wait_state "$d" "DONE 0" 2
a=$(client submit "printf 'a\\000b'; printf 'err' >&2" 10)
wait_state "$a" "DONE 0" 2
client fetch "$a" >actual
printf 'a\000berr' >expected
cmp expected actual

gate=$(client submit "sleep 2" 10)
wait_state "$gate" RUNNING 2
low=$(client submit "echo low" 10 0)
high=$(client submit "echo high" 10 9)
wait_state "$low" "DONE 0" 5
sent() { awk '$2=="sent" && $3==id { print NR; exit }' id="$1" server.log; }
[[ $(sent "$high") -lt $(sent "$low") ]]

gate=$(client submit "sleep 30" 60)
wait_state "$gate" RUNNING 2
aged=$(client submit "echo aged" 10 8)
sleep 3
high2=$(client submit "echo high2" 10 9)
client cancel "$gate" >/dev/null
wait_state "$high2" "DONE 0" 3
[[ $(sent "$aged") -lt $(sent "$high2") ]]

if [[ -n $trace ]]; then
    awk -v a="$high" -v b="$low" -v c="$aged" -v d="$high2" \
        '$2=="sent" && ($3==a || $3==b || $3==c || $3==d)' server.log >"$trace"
fi
echo "PASS binary fetch and priority-aging trace"

