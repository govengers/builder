#!/bin/bash
# The liveness and readiness probe of the database's instances: database-probe.yaml, which "just generate"
# writes from this file, puts it in the place of the operator's own two probes. It asks the instance manager
# what those ask, and adds what a hung primary needs: the operator waits for as long as PostgreSQL's processes
# stand still or its disk does not write, and the manager renews the primary's lease all that time. Probes run
# 10 s apart; readiness fails for the instance at the third failure, liveness ends it at the fourth, so nothing
# here acts on less than about 25 s.
#
# Where the disk hangs, ending the container is not enough: its first process may itself hang in a write, and
# then the kernel leaves PostgreSQL running. Its WAL senders answer on, and the operator chooses no other primary
# while a replica still receives. So readiness, with its third failure, ends PostgreSQL's processes itself.
# Liveness has one failure more, so that the kubelet has the pod as not ready before the container goes.
#
# A failure restarts PostgreSQL (liveness), so only "it hangs" is one: a stopped PostgreSQL (a rewind, a
# fence), one that starts or recovers, and a full disk are none.
#
# usage: bash database-probe.sh liveness|readiness
set -u

role=${1:?liveness or readiness}
# seconds: a write still under way at the next probe hangs. That probe finds it about 10 s old, less where the
# write began late on a loaded node; there a write of 5 to 9 s can fail one probe
stale=5
doomed=25 # seconds: between the second failure in a row, at about 20, and the third, at about 30
look=10 # seconds: a probe stays for its writes until this second of its own; its time limit is 5 s above
wal=/var/lib/postgresql/wal
failures=

# fail notes why the probe fails. The probe goes on: a writer it has started is still to be collected.
fail() {
    failures=${failures:+$failures; }$1
}

# report ends the probe as failed, if anything was noted.
report() {
    [[ -z $failures ]] && return
    echo "$failures" >&2
    exit 1
}

# manager asks the instance manager's status port for $1, as the operator's probe does, within 8 seconds. They
# cover openssl's own start, which takes seconds on a loaded node.
manager() {
    local line
    line=$(printf 'GET %s HTTP/1.0\r\n\r\n' "$1" | timeout 8 openssl s_client -quiet -connect 127.0.0.1:8000 2>/dev/null | head -n 1)
    [[ $line == *" 200 "* ]] || fail "the instance manager does not answer $1 with 200: ${line:-no answer}"
}

# running says whether process $1 is there and has not ended.
running() {
    local status
    read -r _ _ status _ 2>/dev/null <"/proc/$1/stat" && [[ $status != Z ]]
}

# postmaster says whether PostgreSQL's first process is there.
postmaster() {
    local pid name
    read -r pid 2>/dev/null <"$PGDATA/postmaster.pid" && read -r name 2>/dev/null <"/proc/$pid/comm" &&
        [[ $name == postgres ]] && running "$pid"
}

# writing says whether a write into the file $1 is still under way, and puts its age into age, in
# hundredths of a second. A writer counts only once its input is /dev/zero: dd opens that first and the
# volume's file second. Until then it loads itself from the system's disk; a stall of that disk is no hung
# volume, so such a writer is ended, and the probe starts another.
# It looks at the processes: the probe keeps nothing that could be full or hang.
writing() {
    local process name arguments status uptime
    for process in /proc/[0-9]*; do
        read -r name 2>/dev/null <"$process/comm" && [[ $name == dd || $name == setsid ]] || continue # setsid becomes dd
        mapfile -d '' -t arguments 2>/dev/null <"$process/cmdline" # empty once it has ended
        [[ " ${arguments[*]} " == *" of=$1 "* ]] || continue
        if [[ ! $process/fd/0 -ef /dev/zero ]]; then
            kill -KILL "${process#/proc/}" 2>/dev/null
            continue
        fi
        read -r -a status 2>/dev/null <"$process/stat" || continue
        read -r uptime _ </proc/uptime
        age=$((10#${uptime/./} - status[21])) # both since the boot, in hundredths
        return 0
    done
    return 1
}

# end_postgres ends every process of PostgreSQL, the first one first, so that it starts no other. One that is
# stuck in the disk ends when the disk answers, before it runs again: it acknowledges nothing any more.
end_postgres() {
    local first process name
    # the file outlives a killed PostgreSQL, and its number may be another process's by then
    postmaster && read -r first 2>/dev/null <"$PGDATA/postmaster.pid" && kill -KILL "$first" 2>/dev/null
    for process in /proc/[0-9]*; do
        read -r name 2>/dev/null <"$process/comm" && [[ $name == postgres ]] && kill -KILL "${process#/proc/}" 2>/dev/null
    done
}

# begin writes one byte with fsync into each of the volumes, in the background, and puts one whose write of an
# earlier probe is $stale seconds old into hung. Each role has its own file, so that no probe takes the other's
# slow write for its own hung one. A write that fails at once, a full disk, is none.
started=() hung=''
begin() {
    local volume file
    for volume in "$@"; do
        file=$volume/.database-probe-$role
        if writing "$file"; then
            ((age < stale * 100)) || hung=$volume
            if [[ $role == readiness ]] && ((age >= doomed * 100)); then
                end_postgres
                fail "a write to $volume hangs for $((age / 100)) s: PostgreSQL is ended"
                report # at once: the container's end is near, and a result that comes then is thrown away
            fi
            continue
        fi
        postmaster || continue # stopped, or ended above: no new write
        setsid dd if=/dev/zero of="$file" bs=1 count=1 conv=notrunc,fsync </dev/null >/dev/null 2>&1 &
        started+=("$!")
    done
}

# collect stays for the probe's writes as long as its own time allows, never waiting in one: a writer that ends
# meanwhile is collected here. Nobody else would: the container's first process collects only processes called
# postgres, and every other ended one stays.
collect() {
    local deadline pid
    deadline=$((SECONDS + 2 > look ? SECONDS + 2 : look))
    for pid in "${started[@]}"; do
        while running "$pid" && ((SECONDS < deadline)); do sleep 0.1; done
        running "$pid" || wait "$pid" 2>/dev/null
    done
}

# Only a primary's disk is written, and so only a primary's PostgreSQL is ever ended here: a replica whose disk
# hangs holds no commit back, has no lease, and may be the last one the primary's commits rest on. The writes
# come before every question, so that their age counts from the probe's start and no silent manager stops them.
# One that hangs goes on counting when PostgreSQL is gone: the container has to go too, and with it the manager,
# which may still renew the lease.
if [[ ! -e $PGDATA/standby.signal ]]; then
    volumes=("${PGDATA%/*}")
    [[ ! -d $wal ]] || volumes+=("$wal")
    begin "${volumes[@]}"
fi

case $role in
liveness)
    manager /healthz
    # 2 is "no answer", which only a PostgreSQL whose first process is there can owe
    pg_isready -q -t 5 -U postgres -d postgres
    if (($? == 2)) && postmaster; then
        fail "PostgreSQL does not answer"
    fi
    ;;
readiness) manager /readyz ;;
*)
    echo "unknown probe: $role" >&2
    exit 1
    ;;
esac

collect
[[ -z $hung ]] || fail "a write to $hung hangs"
report
exit 0 # only what was noted above fails
