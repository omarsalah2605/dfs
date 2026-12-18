#!/usr/bin/env bash
# Smoke test on the running cluster: register, upload 3 MB, download, compare.
set -euo pipefail
tmp=$(mktemp -d)
kubectl -n dfs port-forward svc/auth 28001:8000 >/dev/null & p1=$!
kubectl -n dfs port-forward svc/metadata 28002:8000 >/dev/null & p2=$!
kubectl -n dfs port-forward svc/registry 28003:8000 >/dev/null & p3=$!
trap 'kill $p1 $p2 $p3; rm -rf "$tmp"' EXIT
AUTH=${AUTH:-localhost:28001} META=${META:-localhost:28002} REG=${REG:-localhost:28003}
for url in "$AUTH" "$META" "$REG"; do
  curl -sf --retry 30 --retry-delay 1 --retry-all-errors "$url/ready" >/dev/null
done
for _ in $(seq 30); do
  up=$(curl -sf "$REG/nodes?status=UP" | grep -o '"base_url"' | wc -l || true)
  [ "$up" -ge 2 ] && break
  sleep 2
done
field() { sed -E "s/.*\"$1\": ?\"?([^\",}]+).*/\1/"; }
token=$(curl -sf "$AUTH/auth/register" -H 'Content-Type: application/json' \
  -d "{\"name\":\"Smoke\",\"email\":\"smoke-$RANDOM$RANDOM@mail.com\",\"password\":\"Strong123\"}" | field token)
head -c 3145728 /dev/urandom > "$tmp/in.bin"
reply=$(curl -sf "$META/files" -H "Authorization: Bearer $token" -F "file=@$tmp/in.bin")
echo "$reply"
curl -sf "$META/files/$(echo "$reply" | field file_id)/download" \
  -H "Authorization: Bearer $token" -o "$tmp/out.bin"
cmp "$tmp/in.bin" "$tmp/out.bin"
echo "SMOKE TEST PASSED"
