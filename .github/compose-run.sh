#!/usr/bin/env bash
# One run of the compose job's project m1 end to end (.github/workflows/sandbox.yml): the run requested with the
# bootstrap key of deploy/compose/.env, its snapshot pushed through the real git route as the CLI pushes it (B64,
# B67), its verdict green and its tree the snapshot's, nothing of its sandbox left (polled with a bound: an agent
# removes the sandbox after it reported, B88), and its log in the server's data. Run from deploy/compose; prints
# the run's id last.
set -euo pipefail

key="$(sed -n 's/^BOOTSTRAP_ADMIN_KEY=//p' .env)"
api=http://127.0.0.1:8080/api/v1
call() { curl -sf -H "Authorization: Bearer $key" -H 'Content-Type: application/json' "$@"; }

requested="$(call -X POST "$api/runs" -d '{"project":"m1","recipe":"check"}')"
run="$(jq -r .id <<< "$requested")"
token="$(jq -r .pushToken <<< "$requested")"
echo "::add-mask::$token"
# a snapshot as the CLI pushes it (B67): P(T) of the tree
snapshot="$(mktemp -d)"
git init --quiet "$snapshot"
echo 'module example.com/m1' > "$snapshot/go.mod"
git -C "$snapshot" add -A
tree="$(git -C "$snapshot" write-tree)"
commit="$(printf 'tree %s\nauthor builder <snapshot@builder.invalid> 946684800 +0000\ncommitter builder <snapshot@builder.invalid> 946684800 +0000\n\nbuilder snapshot\n' "$tree" | git -C "$snapshot" hash-object -w -t commit --stdin)"
git -C "$snapshot" -c "http.extraHeader=Authorization: Basic $(printf '%s:%s' "$run" "$token" | base64 -w0)" \
  push --quiet "http://127.0.0.1:8080/git/m1.git" "$commit:refs/runs/$run"
# a test script may wait on a deadline; the server itself polls nothing (B1)
for _ in $(seq 120); do
  state="$(call "$api/runs/$run" | jq -r .state)"
  if [ "$state" = finished ] || [ "$state" = cancelled ]; then break; fi
  sleep 1
done
call "$api/runs/$run" | jq . >&2
test "$(call "$api/runs/$run" | jq -r .verdict)" = green
test "$(call "$api/runs/$run" | jq -r .tree)" = "$tree"
# nothing of the run's sandbox is left: an agent's carries builder.project, M1's builder.run
left() { docker ps --all --quiet --filter "label=builder.project"; docker ps --all --quiet --filter "label=builder.run"; }
for _ in $(seq 30); do
  [ -z "$(left)" ] && break
  sleep 1
done
test -z "$(left)"
# its log is the server's (the leader's copy of an agent's, B89)
sudo grep -q "green from $run" "/var/lib/builder/runs/$run/log"
echo "$run"
