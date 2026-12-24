#!/bin/bash
# The database's probe (deploy/kubernetes/overlays/example-server/database-probe.sh) against a PostgreSQL of
# the example's image. Runs inside a container of that image, as its postgres user: `just test-database-probe`.
# The instance manager is stood in for by openssl's server; a write that hangs is a probe file that is a pipe
# nobody reads. A real frozen file system and the operator are proofs on a cluster.
set -euo pipefail

probe=${1:?the path of database-probe.sh}
# As in the pod, where process 1 is the instance manager, which collects no ended process but those called
# postgres: run below a first process that does the same, and collects this script.
if (($$ == 1)); then
    exec perl -e '
        my $script = fork;
        exec @ARGV unless $script;
        while (waitpid($script, 1) == 0) { # 1: without waiting
            for my $file (glob "/proc/[0-9]*/stat") {
                open my $handle, "<", $file or next;
                waitpid($1, 1) if (<$handle> // "") =~ /^(\d+) \(postgres\) Z 1 /;
            }
            select(undef, undef, undef, 0.1);
        }
        exit($? >> 8)' bash "$0" "$@"
fi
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
run() { PGDATA=$2 PGPORT=$3 timeout 15 bash -c "$(<"$probe")" database-probe "$1" 2>"$root/said"; } # as the patch runs it
passes() { run "$@" || failed "$4: $1 failed: $(cat "$root/said")"; }
fails() {
    ! run "$1" "$2" "$3" || failed "$5: $1 passed"
    grep -q "$4" "$root/said" || failed "$5: $1 said: $(cat "$root/said")"
}

# processes counts the writes of the probe in state $1: D and S are under way, Z has ended and stays.
processes() {
    local count=0 process
    for process in /proc/[0-9]*; do
        if [[ $(cat "$process/comm" 2>/dev/null) == dd && $(awk '{print $3}' "$process/stat" 2>/dev/null) == "$1" ]]; then
            count=$((count + 1))
        fi
    done
    echo "$count"
}
writers() { echo $(($(processes D) + $(processes S))); }
ended() { processes Z; }

# databases counts the PostgreSQL processes of the container that have not ended.
databases() {
    local count=0 process
    for process in /proc/[0-9]*; do
        if [[ $(cat "$process/comm" 2>/dev/null) == postgres && $(awk '{print $3}' "$process/stat" 2>/dev/null) != Z ]]; then
            count=$((count + 1))
        fi
    done
    echo "$count"
}

# now is the time since the boot in hundredths of a second.
now() {
    local uptime
    read -r uptime _ </proc/uptime
    echo $((10#${uptime/./}))
}

# pipe makes the writes of role $2 into volume $1 hang; thaw lets them end.
pipe() { rm -f "$1/.database-probe-$2" && mkfifo "$1/.database-probe-$2"; }
hang() { pipe "$1" liveness && pipe "$1" readiness; }
thaw() {
    local file
    for file in "$1"/.database-probe-*; do
        [[ -p $file ]] || continue
        timeout 2 cat "$file" >/dev/null || true
        rm -f "$file"
    done
}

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
for _ in $(seq 10); do
    passes liveness "$primary" 5432 "a healthy primary, again"
    passes readiness "$primary" 5432 "a healthy primary, again"
done
[[ $(ended) == 0 ]] || failed "$(ended) ended writers stay after twenty probes"
[[ -f $root/primary/.database-probe-liveness && -f $root/primary/.database-probe-readiness ]] ||
    failed "the primary's volume was not written by both roles"

echo "a failing probe collects its writes too, also a slow one"
manager "500 Internal Server Error"
for role in liveness readiness; do
    pipe "$root/primary" "$role"
    (sleep 2 && cat "$root/primary/.database-probe-$role" >/dev/null) &
    reader=$!
    fails "$role" "$primary" 5432 "instance manager" "an unhealthy manager, a slow disk"
    wait "$reader"
done
sleep 1
[[ $(ended) == 0 && $(writers) == 0 ]] || failed "failed probes leave $(writers) writers, $(ended) ended"
rm "$root/primary"/.database-probe-*
manager "200 OK"

echo "an openssl that takes long to start is no silent manager"
mkdir "$root/late"
printf '#!/bin/bash\nsleep "$LATE"\nexec %s "$@"\n' "$(command -v openssl)" >"$root/late/openssl"
chmod +x "$root/late/openssl"
LATE=4 PATH=$root/late:$PATH passes liveness "$primary" 5432 "an openssl 4 s late"
LATE=7 PATH=$root/late:$PATH passes liveness "$primary" 5432 "an openssl 7 s late"
LATE=7 PATH=$root/late:$PATH passes readiness "$primary" 5432 "an openssl 7 s late"

echo "a healthy replica, and one whose disk hangs"
passes liveness "$replica" 5433 "a healthy replica"
passes readiness "$replica" 5433 "a healthy replica"
[[ -z $(compgen -G "$root/replica/.database-probe*") ]] || failed "the replica's volume was written"
hang "$root/replica"
passes liveness "$replica" 5433 "a replica's hung disk"
passes readiness "$replica" 5433 "a replica's hung disk"
[[ $(writers) == 0 ]] || failed "a replica's probe writes"
pg_ctl -D "$replica" status >/dev/null || failed "a replica's probe stops its PostgreSQL"
rm "$root/replica"/.database-probe-*

echo "a PostgreSQL that stands still"
postmaster=$(head -n 1 "$primary/postmaster.pid")
frozen="$postmaster $(ps -o pid= --ppid "$postmaster")"
kill -STOP $frozen
fails liveness "$primary" 5432 "PostgreSQL does not answer" "a frozen PostgreSQL"
kill -CONT $frozen
passes liveness "$primary" 5432 "a PostgreSQL that goes on"

echo "a disk that is slow, 8.5 s a write, both roles 5 s apart"
pipe "$root/primary" liveness
pipe "$root/primary" readiness
slow() { # one probe of role $1 whose write ends after 8.5 s
    (sleep 8.5 && cat "$root/primary/.database-probe-$1" >/dev/null) &
    PGDATA=$primary PGPORT=5432 timeout 15 bash -c "$(<"$probe")" database-probe "$1" 2>"$root/said-$1" ||
        failed "a slow disk: $1 failed: $(cat "$root/said-$1")"
}
for _ in $(seq 6); do
    slow liveness &
    first=$!
    sleep 5
    slow readiness &
    second=$!
    sleep 5
    wait "$first" || exit 1
    wait "$second" || exit 1
done
sleep 3
[[ $(writers) == 0 && $(ended) == 0 ]] || failed "a slow disk leaves $(writers) writers, $(ended) ended"
rm "$root/primary"/.database-probe-*

echo "a write 2 s old passes; one the next probe finds only 6 s old, begun late on a loaded node, does not"
pipe "$root/primary" readiness
dd if=/dev/zero of="$root/primary/.database-probe-readiness" bs=1 count=1 conv=notrunc,fsync >/dev/null 2>&1 &
sleep 2
passes readiness "$primary" 5432 "a write 2 s old"
sleep 4
fails readiness "$primary" 5432 "hangs" "a write 6 s old"
[[ $(databases) -gt 0 ]] || failed "PostgreSQL killed for a write 6 s old"
thaw "$root/primary"
wait $! || true # a pipe takes no fsync

echo "a probe that is killed with its whole process group leaves its write to be seen"
pipe "$root/primary" readiness
PGDATA=$primary PGPORT=5432 timeout 3 bash -c "$(<"$probe")" database-probe readiness 2>"$root/said" || true
sleep 1
[[ $(writers) == 1 ]] || failed "$(writers) writers after a killed probe, its write wanted"
thaw "$root/primary"
sleep 1

echo "a write that hangs"
hang "$root/primary"
passes liveness "$primary" 5432 "a write just started"
passes readiness "$primary" 5432 "a write just started"
sleep 2
fails liveness "$primary" 5432 "hangs" "a hung write"
fails readiness "$primary" 5432 "hangs" "a hung write"
fails liveness "$primary" 5432 "hangs" "a hung write, again"
[[ $(writers) == 2 ]] || failed "$(writers) writers after five probes of a hung write, one of each role wanted"
[[ $(databases) -gt 0 ]] || failed "PostgreSQL killed for a write younger than 25 s"

echo "a write that has hung for 25 s: the third failure of readiness kills PostgreSQL, liveness never does"
sleep 8 # the readiness probe's write is about 20 s old: its second failure in a row, were it 10 s apart
kill -STOP "$server" # the probe waits 6 s for the manager: the write's age is the one it started with
fails readiness "$primary" 5432 "hangs" "a hung write, before the third failure"
kill -CONT "$server"
sleep 1 # a killed process takes a moment to end
[[ $(databases) -gt 0 ]] || failed "PostgreSQL killed at the second failure"
sleep 3
fails liveness "$primary" 5432 "hangs" "a long hung write, liveness"
sleep 1
[[ $(databases) -gt 0 ]] || failed "the liveness probe kills PostgreSQL"
kill -STOP "$server" # the probe that kills asks nobody: its result has to arrive
before=$(now)
fails readiness "$primary" 5432 "PostgreSQL is ended" "a long hung write"
took=$(($(now) - before))
((took <= 100)) || failed "the probe that kills takes $took hundredths of a second"
kill -CONT "$server"
sleep 1
[[ $(databases) == 0 ]] || failed "$(databases) processes of PostgreSQL live after a write hung for 25 s"
fails liveness "$primary" 5432 "hangs" "a hung write after the kill"
fails readiness "$primary" 5432 "hangs" "a hung write after the kill"
sleep 60 &
other=$! # the number of the killed PostgreSQL, now another process's
sed -i "1s/.*/$other/" "$primary/postmaster.pid"
fails readiness "$primary" 5432 "hangs" "a hung write, the old number reused"
sleep 1
kill -0 "$other" 2>/dev/null || failed "the probe kills the process that has the old number of PostgreSQL"
kill "$other"
thaw "$root/primary"
sleep 1
[[ $(writers) == 0 ]] || failed "a writer stays after the thaw"
start "$primary" 5432
start "$replica" 5433 # the kill took it too: here both instances share what a pod has to itself
passes liveness "$primary" 5432 "after the thaw"
postmaster=$(head -n 1 "$primary/postmaster.pid")

echo "a hung volume of the write-ahead log"
mkdir -p "$wal"
hang "$wal"
passes liveness "$primary" 5432 "a write to the log's volume just started"
sleep 2
fails liveness "$primary" 5432 "$wal hangs" "a hung log volume"
thaw "$wal"
rm -rf "$wal"

echo "a full disk"
ln -sf /dev/full "$root/primary/.database-probe-liveness"
ln -sf /dev/full "$root/primary/.database-probe-readiness"
passes liveness "$primary" 5432 "a full disk"
passes liveness "$primary" 5432 "a disk that stays full"
passes readiness "$primary" 5432 "a full disk"
rm "$root/primary"/.database-probe-*

# Known and accepted: the container's first process collects no ended dd, see docs/deployment.md. One stays for
# each write that outlasts its probe, and nothing else does.
echo "a write that outlasts its probe leaves one ended dd"
left() { # the ended processes of any name but PostgreSQL's
    local count=0 process
    for process in /proc/[0-9]*; do
        if [[ $(cat "$process/comm" 2>/dev/null) != postgres && $(awk '{print $3}' "$process/stat" 2>/dev/null) == Z ]]; then
            count=$((count + 1))
        fi
    done
    echo "$count"
}
before=$(left)
writes=$(ended)
for role in liveness readiness; do
    pipe "$root/primary" "$role"
    passes "$role" "$primary" 5432 "a write that outlasts its probe"
    timeout 2 cat "$root/primary/.database-probe-$role" >/dev/null || failed "$role left no write behind"
done
sleep 1
[[ $(($(left) - before)) == 2 && $(($(ended) - writes)) == 2 && $(writers) == 0 ]] ||
    failed "2 writes that outlasted their probe leave $(($(left) - before)) ended processes, $(writers) writers"
rm "$root/primary"/.database-probe-*

echo "a dd that takes long to load from the system's disk is no hung write"
mkdir "$root/loading"
printf '#!/bin/bash\nsleep 60\nexec /usr/bin/dd "$@"\n' >"$root/loading/dd"
chmod +x "$root/loading/dd"
for probe_number in 1 2 3 4; do # each stays 10 s for its write
    PATH=$root/loading:$PATH passes readiness "$primary" 5432 "a dd still loading, probe $probe_number"
done
pg_ctl -D "$primary" status >/dev/null || failed "PostgreSQL killed for a dd that was still loading"
for process in /proc/[0-9]*; do
    if [[ $(cat "$process/comm" 2>/dev/null) == dd ]]; then kill -KILL "${process#/proc/}" 2>/dev/null || true; fi
done

echo "a crash, a stop and a start that rejects connections"
kill -KILL "$postmaster"
sleep 1
passes liveness "$primary" 5432 "a crashed PostgreSQL"
start "$primary" 5432
passes liveness "$primary" 5432 "after the crash recovery"
pg_ctl -D "$primary" -m fast -w stop >/dev/null
rm -f "$root/primary"/.database-probe-*
passes liveness "$primary" 5432 "a stopped PostgreSQL"
passes readiness "$primary" 5432 "a stopped PostgreSQL"
[[ -z $(compgen -G "$root/primary/.database-probe*") ]] || failed "a stopped PostgreSQL's volume is written"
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
fails readiness "$primary" 5432 "no answer" "a manager that stands still" # said by the probe: in its own time
kill -CONT "$server"
kill "$server"
server=
fails liveness "$primary" 5432 "no answer" "no manager"

echo "PASS"
