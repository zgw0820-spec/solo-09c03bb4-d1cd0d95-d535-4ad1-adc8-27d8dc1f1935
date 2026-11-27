# 节点维护策略存储版本改存服务

节点维护策略自定义资源（`NodeMaintenancePolicy`，集群级，API 组 `ops.example.com`）
的存储版本已切换为 **v1**，但 etcd 中可能仍残留 **v1beta1** 编码的老对象。
本项目提供一个 FastAPI 改存接口，通过 **v1 API 分页读取再原样写回**，让
Kubernetes apiserver 按当前存储版本 v1 把对象重新落盘，最终把 `v1beta1`
从 CRD 的 `status.storedVersions` 中移除。

另提供**指定版本就绪等待接口**：发布脚本更新几份策略后，提交每份的
`(name, uid, generation)` 与整批等待时长，阻塞等待整批在 v1 清单中同时就绪
（见下文「就绪等待 API」）。

## 设计约束与对应实现（改存）

| 约束 | 实现 |
| --- | --- |
| 只处理这一种集群级 CR | 路径、group/plural 全部硬编码；启动迁移前校验 CRD `scope=Cluster`、group 匹配 |
| 迁移期间存储版本固定 v1 | 所有 CR 请求只走 `/apis/ops.example.com/v1/...`；前置校验 `storage=true` 的版本唯一且为 v1，否则拒绝迁移 |
| 分页从 v1 读对象 | `GET .../v1/nodemaintenancepolicies?limit=&continue=` 翻页直到无 `continue` token |
| 让 K8s 实际按 v1 写回 | 对每个对象 `GET` 到的 v1 表示**原样 PUT**（仅携带读到的完整对象与 resourceVersion），由服务端按存储版本重新编码；不增删字段 |
| 不能改策略内容或状态 | 不修改 `spec`/`status` 任何字节；普通写回走主资源端点，替身按 k8s 语义保留 `status` 子资源不被主资源写覆盖 |
| 版本冲突读最新再试 | PUT 收到 409 → 重新 GET 最新对象（全新 resourceVersion）后重试，上限 `MAX_CONFLICT_RETRIES`，退避递增 |
| 已删跳过、不补建 | GET/PUT 收到 404 → 记 `skipped-deleted`，不执行任何创建动作 |
| 全部成功才删旧标记 | 只有遍历完整 **且** 无失败对象时，才 PUT CRD `/status` 移除 `v1beta1`；CRD status 自身 409 也重读重试 |
| 失败保留旧标记并指出出错处 | LIST 失败/对象写回失败/CRD 状态更新失败均直接返回 `status=failed` 报告，含 `error.stage`、出错对象名、分页位置与重跑提示；`storedVersions` 保持不动 |
| 可安全重跑 | 流程幂等：已改存对象再写一次无害；旧标记已移除时只做对象改存不再动 CRD |

## 就绪等待 API（/wait/ready）

发布脚本更新若干策略后，调用 `POST /wait/ready` 等待**整批指定版本同时就绪**：

```json
{
  "timeoutSeconds": 30,
  "policies": [
    {"name": "edge-nodes", "uid": "a0059f91-…", "generation": 2},
    {"name": "default-maintenance", "uid": "119e7141-…", "generation": 2}
  ]
}
```

| 约束 | 实现 |
| --- | --- |
| 只用 v1 的同一份完整清单判定 | 一轮 = 一次完整分页 LIST（v1 路径翻页到底）得到的 name→对象清单；整批目标都用这一份清单判定，不跨轮次拼接 |
| 就绪条件 | 整批每份的 `metadata.uid`、`metadata.generation` 与提交值一致，且 `status.phase=="Ready"`、`status.observedGeneration` 等于目标代 → `status=ready` |
| 错配立即指出 | 清单缺了指定策略（`missing`）、UID 变了（`uid-changed`）、代次超过目标（`generation-exceeded`）→ 立即返回 `status=mismatch`，`mismatches` 逐份给出名称与原因；代次**低于**目标不算错配（发布可能还没被清单观测到），继续等 |
| 读失败期限内重试、不沿用旧清单 | 某轮 LIST 失败则本轮不作任何判定，下一轮重新读；期间不参考任何旧清单 |
| 单实例同一时刻只查一轮 | 进程内一个单 flight 轮询循环，每轮清单给所有已到达的等待请求共用 |
| 新请求不采用到达前发起的查询 | 轮次带序号，请求只参与"自己注册之后才发起"的轮次 |
| 集群不回包也按时超时 | 每个请求用自己的 deadline（`asyncio.wait` 兜底）返回 `status=timeout`，不被挂起的 LIST 拖住 |
| 断开不影响他人 | 客户端断开（uvicorn 下经 `is_disconnected` 检测）或请求被取消，只注销自己；`GET /wait/status` 可观察等待数与轮询状态 |
| 没人等就停止轮询 | 最后一个等待者注销时唤醒轮询循环立即退出；新等待到达时唤醒它立即发起新一轮 |

响应（均 HTTP 200，业务结果看 `status` 字段，与 `/migrate` 风格一致）：

- `ready`：`{status, elapsedSeconds, rounds, ready:[{name,uid,generation,observedGeneration,phase}]}`
- `mismatch`：`{status, elapsedSeconds, rounds, mismatches:[{name,reason,…}], pending:[…]}`
- `timeout`：`{status, elapsedSeconds, rounds, pending:[…], hint}`（`pending` 为最近一次成功判定时的未就绪明细；从未读到清单则列出全部目标）

参数校验（HTTP 422）：`policies` 非空且 ≤200 份、不可重名；`uid` 非空；
`generation ≥ 1`；`0 < timeoutSeconds ≤ WAIT_MAX_TIMEOUT_SECONDS`。

## 目录结构

```
app/
  config.py            环境变量配置（API 地址、分页大小、重试上限、等待轮询参数）
  k8s.py               最小 Kubernetes REST 客户端（httpx，含 5xx 重试）
  migrator.py          改存核心流程与结构化报告
  waiter.py            就绪等待协调器（单 flight 轮询、逐请求 deadline、错配判定）
  main.py              FastAPI 服务（/migrate、/wait/ready、/wait/status、/healthz）
  stub/
    conversion.py      v1beta1 <-> v1 服务端转换（drainTimeout 字符串 <-> 整数秒）
    store.py           内存存储：分页、resourceVersion 乐观锁、status 子资源、
                       generation 服务端自增、故障钩子、模拟控制器调和
    app.py             Kubernetes API 替身（FastAPI），含演示控制端点
tests/                 33 个 pytest 用例（ASGI in-process，无需端口）
scripts/demo.sh        改存端到端演示脚本
scripts/demo-wait.sh   就绪等待演示：两批交错等待、三类错配、超时、断开
docker-compose.yml     替身(18080) + 迁移服务(18000)
Dockerfile             单镜像，按 command 启动两个角色
```

## Docker Compose 启动

```bash
docker compose up --build
# 迁移服务:  http://127.0.0.1:18000
# API 替身:  http://127.0.0.1:18080
```

另开终端运行演示（旧对象改存、并发改策略、遍历中删除、故障重跑）：

```bash
./scripts/demo.sh
```

就绪等待演示（两批交错等待、三类错配立即指出、读失败重试、超时、断开）：

```bash
./scripts/demo-wait.sh
```

## 接口说明

### 改存服务（:18000）

- `POST /migrate` — 执行一次完整改存，同步返回报告。业务失败返回 HTTP 200 +
  `"status": "failed"`（错误详情在 `error` 字段，便于脚本解析）；已有迁移在跑时返回 409。
- `GET /migrate/last` — 最近一次报告。
- `POST /wait/ready` — 等待整批策略的指定 `(uid, generation)` 版本同时就绪
  （语义见上文「就绪等待 API」）。
- `GET /wait/status` — 等待轮询状态：`activeWaits`（在等请求数）、
  `polling`（是否正在轮询）、`roundSeq`/`roundsTotal`。
- `GET /healthz` — 健康检查。

报告字段：`storedVersionsBefore/After`、`pagesProcessed`、`objectsListed`、
`objectsRewritten`、`objectsSkippedDeleted`、`objectsFailed`、逐对象 `results`
（含尝试次数、冲突重试次数）、`error.stage/message/hint`。

### Kubernetes API 替身（:18080）

业务端点与真实 apiserver 同形：CRD GET、CRD `/status` PUT、CR 的
list/get/put/status/delete。另有演示控制端点（真实集群中不存在）：

- `POST /__control/reset` — 恢复 3 个 v1beta1 编码种子对象
- `GET  /__control/storage` — 查看每个对象**实际存储版本**、uid、generation、spec/status 与 CRD storedVersions
- `POST /__control/seed-v1beta1` — 以 v1beta1 编码直接写入对象
- `POST /__control/reconcile` — 模拟控制器调和：把指定（或全部）对象的
  `status.phase`/`status.observedGeneration` 推进到当前 generation；
  支持 `delaySeconds` 延迟执行（模拟异步控制器）
- `PUT  /__control/hooks` — 注入故障/并发：
  - `concurrentEdit`：指定对象首次 PUT 时模拟控制器并发改 spec 并返回 409
  - `deleteOnFirstList`：翻第二页前删除指定对象
  - `put500Once`：指定对象首次写回一次性 500（验证 5xx 重试）
  - `put500` + `repeat:true`：指定对象持续 500（验证失败保留旧标记）
  - `list500` + `repeat:true`：LIST 持续失败

## 手工请求示例

```bash
# 初始状态：三个对象 storageVersion 全是 v1beta1
curl -s http://127.0.0.1:18080/__control/storage | jq '.storedVersions, [.objects[].storageVersion]'

# 执行改存
curl -s -X POST http://127.0.0.1:18000/migrate | jq .

# 并发改策略演示：注入 409 后再迁移
curl -s -X PUT http://127.0.0.1:18080/__control/hooks -H 'Content-Type: application/json' \
  -d '{"concurrentEdit": {"name": "edge-nodes", "patch": {"maxUnavailable": 7}}}'
curl -s -X POST http://127.0.0.1:18000/migrate | jq '.results, .status'

# 就绪等待：发布（GET->改 spec->PUT，服务端 generation 自增）后等待指定版本
obj=$(curl -s http://127.0.0.1:18080/apis/ops.example.com/v1/nodemaintenancepolicies/edge-nodes)
resp=$(jq '.spec.maxUnavailable=9' <<<"$obj" | curl -s -X PUT \
  http://127.0.0.1:18080/apis/ops.example.com/v1/nodemaintenancepolicies/edge-nodes \
  -H 'Content-Type: application/json' -d @-)
uid=$(jq -r .metadata.uid <<<"$resp"); gen=$(jq .metadata.generation <<<"$resp")
curl -s -X POST http://127.0.0.1:18080/__control/reconcile -H 'Content-Type: application/json' \
  -d '{"names": ["edge-nodes"], "delaySeconds": 2}'   # 模拟控制器 2s 后调和
curl -s -X POST http://127.0.0.1:18000/wait/ready -H 'Content-Type: application/json' \
  -d "{\"timeoutSeconds\": 10, \"policies\": [{\"name\": \"edge-nodes\", \"uid\": \"$uid\", \"generation\": $gen}]}" | jq .
```

## 本地无 Docker 运行（本仓库实测方式）

```bash
python3 -m uvicorn app.stub.app:app --port 18080 &
KUBERNETES_API_URL=http://127.0.0.1:18080 PAGE_LIMIT=2 \
  python3 -m uvicorn app.main:app --port 18000
python3 -m pytest tests/ -q
./scripts/demo.sh
./scripts/demo-wait.sh
```

## 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `KUBERNETES_API_URL` | `http://127.0.0.1:8080` | apiserver/替身地址 |
| `PAGE_LIMIT` | `500` | 分页大小（compose 与测试中设为 2 以强制翻页） |
| `MAX_CONFLICT_RETRIES` | `5` | 409 冲突重读重试上限（对象与 CRD status 共用） |
| `MAX_SERVER_RETRIES` | `3` | 5xx/传输层错误的 HTTP 客户端重试上限 |
| `RETRY_BACKOFF_SECONDS` | `0.2` | 线性退避基数 |
| `WAIT_POLL_INTERVAL_SECONDS` | `1.0` | 就绪等待单 flight 轮询间隔（compose 设为 0.5） |
| `WAIT_MAX_TIMEOUT_SECONDS` | `300` | 单批等待时长上限 |

## 与真实集群对接时的差异

替身只实现本任务所需语义。接入真实 apiserver 时：
`KubernetesClient` 改用 kubeconfig/ServiceAccount 认证（SA 需该 CR 的
get/list/update 与 CRD 的 get/update/status 权限）；转换由 apiserver 的
conversion webhook 完成；其余迁移流程与报告语义不变。
