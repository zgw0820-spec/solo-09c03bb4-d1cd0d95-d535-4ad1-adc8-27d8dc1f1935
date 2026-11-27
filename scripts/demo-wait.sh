#!/usr/bin/env bash
# 端到端演示：发布脚本更新几份节点维护策略后，用 /wait/ready 等待
# “指定版本同时就绪”。覆盖：两批交错等待、三类错配立即指出、
# 读失败重试、按各自时限超时、客户端断开不影响他人、没人等就停止轮询。
#
# 用法（compose 已启动后）:
#   ./scripts/demo-wait.sh
# 也可指向自定义地址:
#   MIGRATOR=http://127.0.0.1:18000 STUB=http://127.0.0.1:18080 ./scripts/demo-wait.sh
set -euo pipefail

MIGRATOR="${MIGRATOR:-http://127.0.0.1:18000}"
STUB="${STUB:-http://127.0.0.1:18080}"
V1="$STUB/apis/ops.example.com/v1/nodemaintenancepolicies"

p() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
wait_api() { # $1=url
  for _ in $(seq 1 30); do
    curl -fsS "$1/healthz" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "service not ready: $1" >&2
  exit 1
}

# 发布一份策略：GET 最新对象 -> 改 spec -> PUT（服务端自增 generation）。
# 输出 "<uid> <generation>"，即发布脚本要等待的版本坐标。
publish() { # $1=name  $2=jq 的 spec 修改表达式
  local name="$1" filter="$2" obj updated
  obj=$(curl -fsS "$V1/$name")
  updated=$(jq "$filter" <<<"$obj")
  curl -fsS -X PUT "$V1/$name" -H 'Content-Type: application/json' -d "$updated" \
    | jq -r '"\(.metadata.uid) \(.metadata.generation)"'
}

wait_api "$STUB"
wait_api "$MIGRATOR"

p "0. 重置替身到初始状态"
curl -fsS -X POST "$STUB/__control/reset" >/dev/null
curl -fsS "$STUB/__control/storage" \
  | jq '{objects: [.objects[] | {name, generation, phase: .status.phase, observed: .status.observedGeneration}]}'

p "1. 发布脚本更新两批策略（批A: default-maintenance+edge-nodes；批B: database-keepers）"
read -r UA GA <<<"$(publish default-maintenance '.spec.maxUnavailable=2')"
read -r UB GB <<<"$(publish edge-nodes '.spec.drainTimeoutSeconds=180')"
read -r UC GC <<<"$(publish database-keepers '.spec.maintenanceWindow="Sun 04:00-06:00"')"
echo "批A: default-maintenance(uid=$UA gen=$GA)  edge-nodes(uid=$UB gen=$GB)"
echo "批B: database-keepers(uid=$UC gen=$GC)"

BATCH_A=$(jq -n --arg n1 default-maintenance --arg u1 "$UA" --argjson g1 "$GA" \
                --arg n2 edge-nodes          --arg u2 "$UB" --argjson g2 "$GB" \
  '{timeoutSeconds: 30, policies: [{name:$n1,uid:$u1,generation:$g1},
                                   {name:$n2,uid:$u2,generation:$g2}]}')
BATCH_B=$(jq -n --arg n1 database-keepers --arg u1 "$UC" --argjson g1 "$GC" \
  '{timeoutSeconds: 30, policies: [{name:$n1,uid:$u1,generation:$g1}]}')

p "2. 两批交错等待：控制器错峰调和（B 约 2s 就绪；A 的两份分别约 4s、6s 就绪）"
curl -fsS -X POST "$STUB/__control/reconcile" -H 'Content-Type: application/json' \
  -d '{"names":["database-keepers"],"delaySeconds":2}'   | jq -c .
curl -fsS -X POST "$STUB/__control/reconcile" -H 'Content-Type: application/json' \
  -d '{"names":["default-maintenance"],"delaySeconds":4}' | jq -c .
curl -fsS -X POST "$STUB/__control/reconcile" -H 'Content-Type: application/json' \
  -d '{"names":["edge-nodes"],"delaySeconds":6}'          | jq -c .

T0=$SECONDS
( curl -fsS -X POST "$MIGRATOR/wait/ready" -H 'Content-Type: application/json' -d "$BATCH_A" \
    | jq '{batch:"A", status, elapsedSeconds, rounds, ready:[.ready[].name]}' > /tmp/wait_batch_a.json ) &
( curl -fsS -X POST "$MIGRATOR/wait/ready" -H 'Content-Type: application/json' -d "$BATCH_B" \
    | jq '{batch:"B", status, elapsedSeconds, rounds, ready:[.ready[].name]}' > /tmp/wait_batch_b.json ) &
sleep 1
echo "等待进行中，轮询状态（两批共享单 flight 轮询）:"
curl -fsS "$MIGRATOR/wait/status" | jq -c .
wait
echo "两批均已返回（总耗时约 $((SECONDS-T0))s；B 先就绪，A 等齐两份才返回）:"
cat /tmp/wait_batch_a.json /tmp/wait_batch_b.json
echo "轮询已随等待清零而停止:"
curl -fsS "$MIGRATOR/wait/status" | jq -c .

p "3. 错配一：清单缺了指定策略 => 立即指出哪份及原因"
curl -fsS -X POST "$MIGRATOR/wait/ready" -H 'Content-Type: application/json' \
  -d '{"timeoutSeconds": 10, "policies": [{"name": "ghost", "uid": "u-x", "generation": 1}]}' \
  | jq '{status, elapsedSeconds, mismatches}'

p "4. 错配二：UID 变了（对象被删除重建）=> 立即指出"
curl -fsS -X DELETE "$V1/edge-nodes" >/dev/null
curl -fsS -X POST "$STUB/__control/seed-v1beta1" -H 'Content-Type: application/json' -d '{
  "apiVersion": "ops.example.com/v1beta1", "kind": "NodeMaintenancePolicy",
  "metadata": {"name": "edge-nodes"},
  "spec": {"drainTimeout": "3m", "maxUnavailable": 2, "nodeSelector": {"zone": "edge"},
           "maintenanceWindow": "Sun 01:00-03:00"},
  "status": {"phase": "Ready", "observedGeneration": 1}}' >/dev/null
curl -fsS -X POST "$MIGRATOR/wait/ready" -H 'Content-Type: application/json' \
  -d "{\"timeoutSeconds\": 10, \"policies\": [{\"name\": \"edge-nodes\", \"uid\": \"$UB\", \"generation\": $GB}]}" \
  | jq '{status, elapsedSeconds, mismatches}'

p "5. 错配三：等待期间代次被再次推高 => 立即指出"
read -r UD GD <<<"$(publish database-keepers '.spec.maxUnavailable=5')"
echo "database-keepers 又被改了一次（gen $GC -> $GD）"
curl -fsS -X POST "$MIGRATOR/wait/ready" -H 'Content-Type: application/json' \
  -d "{\"timeoutSeconds\": 10, \"policies\": [{\"name\": \"database-keepers\", \"uid\": \"$UC\", \"generation\": $GC}]}" \
  | jq '{status, elapsedSeconds, mismatches}'

p "6. 超时：发布后一直不就绪 => 按自己的时限返回 timeout"
read -r UE GE <<<"$(publish default-maintenance '.spec.maxUnavailable=3')"
curl -fsS -X POST "$MIGRATOR/wait/ready" -H 'Content-Type: application/json' \
  -d "{\"timeoutSeconds\": 3, \"policies\": [{\"name\": \"default-maintenance\", \"uid\": \"$UE\", \"generation\": $GE}]}" \
  | jq '{status, elapsedSeconds, pending}'

p "7. 断开一个请求不影响其他等待；没人等就停止轮询"
read -r UF GF <<<"$(publish database-keepers '.spec.maxUnavailable=6')"
LONG_WAIT=$(jq -n --arg u "$UF" --argjson g "$GF" \
  '{timeoutSeconds: 30, policies: [{name:"database-keepers",uid:$u,generation:$g}]}')
curl -s -X POST "$MIGRATOR/wait/ready" -H 'Content-Type: application/json' \
  -d "$LONG_WAIT" >/dev/null 2>&1 &
CURL_PID=$!
sleep 1
kill "$CURL_PID" 2>/dev/null || true
echo "已 kill 掉一个等待中的客户端（其请求随即被注销）"
sleep 1
echo "此时另一批照常等待并就绪："
read -r UG GG <<<"$(publish edge-nodes '.spec.maxUnavailable=8')"
curl -fsS -X POST "$STUB/__control/reconcile" -H 'Content-Type: application/json' \
  -d '{"names":["edge-nodes"],"delaySeconds":1}' >/dev/null
curl -fsS -X POST "$MIGRATOR/wait/ready" -H 'Content-Type: application/json' \
  -d "{\"timeoutSeconds\": 10, \"policies\": [{\"name\": \"edge-nodes\", \"uid\": \"$UG\", \"generation\": $GG}]}" \
  | jq '{status, elapsedSeconds}'
echo "所有等待结束后，轮询停止:"
curl -fsS "$MIGRATOR/wait/status" | jq -c .

p "演示完成"
