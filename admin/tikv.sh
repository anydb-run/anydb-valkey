#!/usr/bin/env bash
# Sourced by test.sh. Keep data in the disposable containers only.
docker_dir=$(cd "${ANYDB_DOCKER_DIR:-../../../../docker}" && pwd)
for file in conf/pd.toml conf/tikv.toml seccomp/tikv.json; do
  [[ -f $docker_dir/$file ]] || { echo "Missing $docker_dir/$file" >&2; exit 1; }
done
cid_dir=$(mktemp -d /tmp/anydb-tikv.XXXXXXXX)
remove_test_cluster() {
  local file
  for file in "$cid_dir/tikv" "$cid_dir/pd"; do
    if [[ -s $file ]]; then
      docker rm -fv "$(<"$file")" >/dev/null || true
    fi
  done
  rm -f "$cid_dir/tikv" "$cid_dir/pd"
  rmdir "$cid_dir"
}
trap remove_test_cluster EXIT
trap 'exit 1' INT TERM
docker run -d --rm --cidfile "$cid_dir/pd" --pull=never -p 127.0.0.1:42379:42379 -p 127.0.0.1:42160:42160 \
  -v "$docker_dir/conf/pd.toml:/pd.toml:ro" anydb/pd:latest \
  --name=pd --data-dir=/tmp/pd --client-urls=http://0.0.0.0:42379 \
  --peer-urls=http://127.0.0.1:42380 --advertise-client-urls=http://127.0.0.1:42379 \
  --advertise-peer-urls=http://127.0.0.1:42380 --initial-cluster=pd=http://127.0.0.1:42380 --config=/pd.toml >/dev/null
docker run -d --rm --cidfile "$cid_dir/tikv" --pull=never --network "container:$(<"$cid_dir/pd")" \
  --security-opt "seccomp=$docker_dir/seccomp/tikv.json" \
  -v "$docker_dir/conf/tikv.toml:/tikv.toml:ro" anydb/tikv:latest \
  --config=/tikv.toml --addr=0.0.0.0:42160 --advertise-addr=127.0.0.1:42160 \
  --status-addr=127.0.0.1:42180 --data-dir=/tmp/tikv --pd-endpoints=127.0.0.1:42379 >/dev/null
export ANYDB_TEST_PD=127.0.0.1:42379
deadline=$((SECONDS + 30))
while (( SECONDS < deadline )); do
  if curl -fsS --max-time 1 "http://$ANYDB_TEST_PD/pd/api/v1/stores" 2>/dev/null | grep -Eq '"state_name":[[:space:]]*"Up"'; then
    break
  fi
  sleep 0.1
done
(( SECONDS < deadline )) || {
  echo "TiKV startup timed out" >&2
  exit 1
}

# anydbd validates both configured resource groups before opening listeners.
for name in anydb_external anydb_internal; do
  group_url="http://$ANYDB_TEST_PD/resource-manager/api/v1/config/group"
  body="{\"name\":\"$name\",\"mode\":1,\"r_u_settings\":{\"r_u\":{\"settings\":{\"fill_rate\":1000000,\"burst_limit\":-1}}},\"priority\":0}"
  deadline=$((SECONDS + 10))
  while (( SECONDS < deadline )); do
    if curl -fsS --max-time 1 "$group_url/$name" >/dev/null 2>&1; then
      break
    fi
    if curl -fsS --max-time 1 -X POST -H 'Content-Type: application/json' \
      --data "$body" "$group_url" >/dev/null 2>&1; then
      break
    fi
    sleep 0.1
  done
  if ! curl -fsS --max-time 1 "$group_url/$name" >/dev/null 2>&1; then
    echo "PD resource group startup timed out: $name" >&2
    exit 1
  fi
done
