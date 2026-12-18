#!/usr/bin/env bash
set -euo pipefail
usage() {
  echo "Usage: ./test.sh [--all|--policy|--tikv|--ledger]" >&2
  exit 2
}
(( $# <= 1 )) || usage
mode=${1-}
case "$mode" in
  ""|--all|--policy|--tikv|--ledger) ;;
  *) usage ;;
esac

# Resolve paths before Cargo or the fixture changes the working directory.
executable() {
  local path
  path=$(command -v "$1") && [[ -x $path ]] || {
    echo "Executable not found: $1" >&2
    return 1
  }
  realpath "$path"
}
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if [[ -n ${CARGO_TARGET_DIR:-} && $CARGO_TARGET_DIR != /* ]]; then
  export CARGO_TARGET_DIR="$PWD/$CARGO_TARGET_DIR"
fi
if [[ $mode != --tikv ]]; then
  VALKEY_SERVER=$(executable "${VALKEY_SERVER:-valkey-server}")
  export VALKEY_SERVER
fi
if [[ -n $mode ]]; then
  VALKEY_CLI=$(executable "${VALKEY_CLI:-valkey-cli}")
  export VALKEY_CLI
fi
if [[ $mode == --tikv || $mode == --all ]]; then
  ANYDBD_BIN=$(executable "${ANYDBD_BIN:-${CARGO_TARGET_DIR:-$root/target}/debug/anydbd}")
  export ANYDBD_BIN
fi

cd "$root/admin/api"
admin() {
  CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}" cargo nextest run --all-features --no-fail-fast "$@"
}
if [[ -z $mode ]]; then
  admin
  exit
fi
if [[ $mode != --policy && -z ${ANYDB_TEST_PD:-} ]]; then
  source ./tikv.sh
fi
case "$mode" in
  --tikv)
    status=0
    admin --test valkey --run-ignored only _anydb_tikv || status=$?
    (cd "$root" && ./test.sh -p anydb_srv --test mixed_live --run-ignored only mixed_deployment_usage_anydbd --no-fail-fast) || status=$?
    exit "$status" ;;
  --all) admin --run-ignored all ;;
esac

# Keep the local Valkey trap separate from the outer TiKV cleanup trap.
(
  dir=$(mktemp -d /tmp/anydb-policy.XXXXXXXX)
  socket="$dir/group.sock"
  pid=
  cleanup() {
    if [[ -n ${pid:-} ]]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" || true
    fi
    rm -rf "$dir"
  }
  trap cleanup EXIT
  cat >"$dir/acl" <<'ACL'
user default off
user platform on >fixture ~* +@all
user publisher on >publish ~usage:* +eval +evalsha +hget +hset +hsetnx
user policy on >local-policy ~group ~cpu:org:* ~cpu:user:* +hget +eval_ro +sinter
ACL
  "$VALKEY_SERVER" --port 0 --dir "$dir" --save '' --unixsocket "$socket" --aclfile "$dir/acl" >"$dir/group.log" &
  pid=$!
  platform() { VALKEYCLI_AUTH=fixture "$VALKEY_CLI" --raw -s "$socket" --user platform "$@"; }
  for ((i=0; i<200; i++)); do
    if [[ -S $socket && $(platform PING 2>/dev/null) == PONG ]]; then
      break
    fi
    kill -0 "$pid" 2>/dev/null || { cat "$dir/group.log"; exit 1; }
    sleep 0.01
  done
  (( i < 200 )) || { cat "$dir/group.log"; exit 1; }
  target=()
  if [[ $mode != --ledger ]]; then
    [[ $(platform HSET group 1 11 2 30000) == 2 ]]
    [[ $(platform SADD cpu:org:42 2) == 1 ]]
    [[ $(platform SADD cpu:user:42:7 2) == 1 ]]
    export ANYDB_POLICY_SOCKET="$socket" ANYDB_POLICY_PASSWORD=local-policy ANYDB_TEST_PLATFORM_PASSWORD=fixture
    target+=(--test policy_live)
  fi
  if [[ $mode != --policy ]]; then
    [[ $(platform HSET org 43 '{"name":"org","status":"active"}') == 1 ]]
    [[ $(platform HSET org 44 '{"name":"other","status":"active"}') == 1 ]]
    export ANYDB_TEST_BILLING_SOCKET="$socket"
    target+=(--test ledger_live)
  fi
  cd "$root"
  ./test.sh -p anydb_srv "${target[@]}" --run-ignored only --no-fail-fast
  # The disposable standard Valkey is the trusted backend store. This check
  # verifies the published physical row; it is not an organization entry test.
  # Organization entry permission and confirmation checks run against anydbd
  # in the API suite and the --tikv ignored tests.
  if [[ $mode != --policy ]]; then
    [[ $(VALKEYCLI_AUTH=fixture "$VALKEY_CLI" --raw -s "$socket" --user platform HGET usage:42:202701 pg:9) == *'"cpu_us":3'* ]]
    [[ $(VALKEYCLI_AUTH=fixture "$VALKEY_CLI" --raw -s "$socket" --user platform HGET usage:43:202701 pg:19) == *'"cpu_us":5'* ]]
  fi
)
