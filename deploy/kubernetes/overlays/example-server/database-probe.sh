#!/bin/bash
# The liveness and readiness probe of the database's instances: database-probe.yaml, which "just generate"
# writes from this file, puts it in the place of the operator's own two probes. It asks the instance manager what those ask, and adds what a hung primary needs:
# the operator waits for as long as PostgreSQL's processes stand still or its disk does not write, and the
# manager renews the primary's lease all that time. Kubelet's three failures, 10 s apart, end the instance, so
# nothing here acts on less than about 25 s.
#
# A failure restarts PostgreSQL (liveness), so only "it hangs" is one: a stopped PostgreSQL (a rewind, a
# fence), one that starts or recovers, and a full disk are none.
#
# usage: bash database-probe.sh liveness|readiness
set -u

role=${1:?liveness or readiness}
state=/dev/shm # in memory: nothing the probe keeps lies on a disk that may hang
stale=5        # a write that takes this long hangs
wal=/var/lib/postgresql/wal

fail() {
    echo "$1" >&2
    exit 1
}

# manager asks the instance manager's status port for $1, as the operator's probe does, within $2 seconds.
manager() {
    local line
    line=$(printf 'GET %s HTTP/1.0\r\n\r\n' "$1" | timeout "$2" openssl s_client -quiet -connect 127.0.0.1:8000 2>/dev/null | head -n 1)
    [[ $line == *" 200 "* ]] || fail "the instance manager does not answer $1 with 200: ${line:-no answer}"
}

# postmaster says whether PostgreSQL's first process is there.
postmaster() {
    local pid name
    read -r pid 2>/dev/null <"$PGDATA/postmaster.pid" && read -r name 2>/dev/null <"/proc/$pid/comm" && [[ $name == postgres ]]
}

# in_flight says whether process $1 is still writing: a writer that ended may wait to be reaped.
in_flight() {
    local name status
    read -r name 2>/dev/null <"/proc/$1/comm" && [[ $name == dd ]] &&
        read -r _ _ status _ 2>/dev/null <"/proc/$1/stat" && [[ $status != Z ]]
}

# writes writes one byte with fsync into the volume at $1, in the background, one writer at a time, and fails
# once that write has been under way for $stale seconds. A write that fails at once, a full disk, is none.
writes() {
    local key=$state/database-probe${1//\//_}
    (
        flock -w 1 9 || exit 0
        if read -r pid started 2>/dev/null <"$key" && in_flight "$pid"; then
            ((EPOCHSECONDS - started < stale))
            exit
        fi
        setsid dd if=/dev/zero of="$1/.database-probe" bs=1 count=1 conv=notrunc,fsync </dev/null >/dev/null 2>&1 9>&- &
        echo "$! $EPOCHSECONDS" >"$key"
    ) 9>"$key.lock" || fail "a write to $1 hangs"
}

case $role in
liveness)
    manager /healthz 3
    # 2 is "no answer", which only a PostgreSQL whose first process is there can owe
    pg_isready -q -t 5 -U postgres -d postgres
    if (($? == 2)) && postmaster; then
        fail "PostgreSQL does not answer"
    fi
    ;;
readiness) manager /readyz 6 ;;
*) fail "unknown probe: $role" ;;
esac

# Only a primary's disk is written: a replica whose disk hangs holds no commit back, and it has no lease.
if [[ ! -e $PGDATA/standby.signal ]] && postmaster; then
    writes "${PGDATA%/*}"
    if [[ -d $wal ]]; then
        writes "$wal"
    fi
fi
