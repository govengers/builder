#!/bin/bash
# The database's probe (deploy/kubernetes/overlays/example-server/database-probe.sh) against a PostgreSQL of
# the example's image. Runs inside a container of that image, as its postgres user: `just test-database-probe`.
# The instance manager is stood in for by openssl's server; a write that hangs is a probe file that is a pipe
# nobody reads. A real frozen file system and the operator are proofs on a cluster.
set -euo pipefail

probe=${1:?the path of database-probe.sh}
root=$(mktemp -d)
export PGHOST=$root PGUSER=postgres
primary=$root/primary/pgdata
replica=$root/replica/pgdata
wal=/var/lib/postgresql/wal
server=

cleanup() {
    kill -CONT ${server:-} 2>/dev/null || true
    kill ${server:-} 2>/dev/null || true
    for data in "$primary" "$replica"; do pg_ctl -D "$data" -m immediate stop >/dev/null 2>&1 || true; done
}
trap cleanup EXIT

failed() {
    echo "FAIL: $1" >&2
    exit 1
}

# run is the probe of role $1 on the instance in $2 at port $3.
run() { PGDATA=$2 PGPORT=$3 timeout 12 bash -c "$(<"$probe")" database-probe "$1" 2>"$root/said"; } # as the patch runs it
passes() { run "$@" || failed "$4: $1 failed: $(cat "$root/said")"; }
fails() {
    ! run "$1" "$2" "$3" || failed "$5: $1 passed"
    grep -q "$4" "$root/said" || failed "$5: $1 said: $(cat "$root/said")"
}

# writers are the processes of the probe's writes.
writers() {
    local count=0 comm
    for comm in /proc/[0-9]*/comm; do
        if [[ $(cat "$comm" 2>/dev/null) == dd && $(awk '{print $3}' "${comm%comm}stat" 2>/dev/null) != Z ]]; then
            count=$((count + 1))
        fi
    done
    echo "$count"
}

# hang makes the next write into volume $1 hang; thaw lets it end.
hang() { rm -f "$1/.database-probe" && mkfifo "$1/.database-probe"; }
thaw() {
    timeout 5 cat "$1/.database-probe" >/dev/null || true
    rm -f "$1/.database-probe"
}
forget() { rm -f /dev/shm/database-probe*; }

manager() { # the status the instance manager answers with
    for path in healthz readyz; do printf 'HTTP/1.0 %s\r\n\r\n' "$1" >"$root/manager/$path"; done
}
mkdir -p "$root/manager"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost -keyout "$root/key" -out "$root/certificate" 2>/dev/null
manager "200 OK"
(cd "$root/manager" && exec openssl s_server -quiet -HTTP -accept 8000 -cert "$root/certificate" -key "$root/key" >/dev/null 2>&1) &
server=$!

initdb -D "$primary" -U postgres >/dev/null
options() { echo "-p $1 -k $root -c listen_addresses=localhost"; }
start() { pg_ctl -D "$1" -o "$(options "$2")" -l "$root/log$2" -w start >/dev/null; }
start "$primary" 5432
pg_basebackup -h "$root" -p 5432 -D "$replica" -R
start "$replica" 5433
for _ in $(seq 50); do run liveness "$primary" 5432 && break; sleep 0.2; done

echo "a healthy primary"
passes liveness "$primary" 5432 "a healthy primary"
passes readiness "$primary" 5432 "a healthy primary"
[[ -f $root/primary/.database-probe ]] || failed "the primary's volume was not written"

echo "a healthy replica, and one whose disk hangs"
passes liveness "$replica" 5433 "a healthy replica"
passes readiness "$replica" 5433 "a healthy replica"
[[ ! -e $root/replica/.database-probe ]] || failed "the replica's volume was written"
hang "$root/replica"
passes liveness "$replica" 5433 "a replica's hung disk"
[[ $(writers) == 0 ]] || failed "a replica's probe writes"
rm "$root/replica/.database-probe"

echo "a PostgreSQL that stands still"
postmaster=$(head -n 1 "$primary/postmaster.pid")
frozen="$postmaster $(ps -o pid= --ppid "$postmaster")"
kill -STOP $frozen
fails liveness "$primary" 5432 "PostgreSQL does not answer" "a frozen PostgreSQL"
kill -CONT $frozen
passes liveness "$primary" 5432 "a PostgreSQL that goes on"

echo "a write that hangs"
forget
hang "$root/primary"
passes liveness "$primary" 5432 "a write just started"
sleep 6
fails liveness "$primary" 5432 "hangs" "a hung write"
fails readiness "$primary" 5432 "hangs" "a hung write"
fails liveness "$primary" 5432 "hangs" "a hung write, again"
[[ $(writers) == 1 ]] || failed "$(writers) writers after four probes of a hung write"
thaw "$root/primary"
sleep 1
[[ $(writers) == 0 ]] || failed "the writer stays after the thaw"
passes liveness "$primary" 5432 "after the thaw"

echo "a hung volume of the write-ahead log"
mkdir -p "$wal"
forget
hang "$wal"
passes liveness "$primary" 5432 "a write to the log's volume just started"
sleep 6
fails liveness "$primary" 5432 "$wal hangs" "a hung log volume"
thaw "$wal"
rm -rf "$wal"

echo "a full disk"
forget
ln -sf /dev/full "$root/primary/.database-probe"
passes liveness "$primary" 5432 "a full disk"
sleep 6
passes liveness "$primary" 5432 "a disk that stays full"
passes readiness "$primary" 5432 "a full disk"
rm "$root/primary/.database-probe"

echo "a crash, a stop and a start that rejects connections"
kill -KILL "$postmaster"
sleep 1
passes liveness "$primary" 5432 "a crashed PostgreSQL"
start "$primary" 5432
passes liveness "$primary" 5432 "after the crash recovery"
pg_ctl -D "$primary" -m fast -w stop >/dev/null
passes liveness "$primary" 5432 "a stopped PostgreSQL"
pg_ctl -D "$replica" -m fast -w stop >/dev/null
echo "hot_standby = off" >>"$replica/postgresql.auto.conf"
pg_ctl -D "$replica" -o "$(options 5433)" -l "$root/log5433" -W start >/dev/null
sleep 2
status=0
pg_isready -q -p 5433 -d postgres || status=$?
[[ $status == 1 ]] || failed "the replica does not reject connections (pg_isready: $status)"
passes liveness "$replica" 5433 "a PostgreSQL that recovers"

echo "the instance manager"
manager "500 Internal Server Error"
fails liveness "$primary" 5432 "instance manager" "an unhealthy manager"
fails readiness "$primary" 5432 "instance manager" "a manager that is not ready"
manager "200 OK"
passes liveness "$primary" 5432 "a healthy manager"
kill -STOP "$server"
fails liveness "$primary" 5432 "no answer" "a manager that stands still"
kill -CONT "$server"
kill "$server"
server=
fails liveness "$primary" 5432 "no answer" "no manager"

echo "PASS"
