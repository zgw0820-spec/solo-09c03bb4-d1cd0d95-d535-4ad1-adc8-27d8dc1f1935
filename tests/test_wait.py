"""指定版本就绪等待（/wait/ready）的关键流程测试。"""
from __future__ import annotations

import asyncio
import time

import pytest

from app import config
from app.k8s import ApiError, KubernetesClient

V1_BASE = "/apis/ops.example.com/v1/nodemaintenancepolicies"


async def _storage(stub_client):
    r = await stub_client.get("/__control/storage")
    assert r.status_code == 200
    return r.json()


def _entry(view, name):
    return next(o for o in view["objects"] if o["name"] == name)


async def _publish(stub_client, name, **spec_changes):
    """模拟发布脚本：GET 最新对象 -> 改 spec -> PUT，返回 (uid, generation)。"""
    r = await stub_client.get(f"{V1_BASE}/{name}")
    assert r.status_code == 200
    obj = r.json()
    obj["spec"].update(spec_changes)
    r2 = await stub_client.put(f"{V1_BASE}/{name}", json=obj)
    assert r2.status_code == 200
    out = r2.json()
    return out["metadata"]["uid"], out["metadata"]["generation"]


def _payload(policies, timeout=5.0):
    return {
        "timeoutSeconds": timeout,
        "policies": [
            {"name": n, "uid": u, "generation": g} for (n, u, g) in policies
        ],
    }


# ---------------------------------------------------------------- 就绪路径
async def test_ready_immediately_when_manifest_already_matches(client, stub_client):
    await stub_client.post("/__control/reconcile", json={"names": ["default-maintenance"]})
    view = await _storage(stub_client)
    e = _entry(view, "default-maintenance")

    r = await client.post("/wait/ready", json=_payload(
        [("default-maintenance", e["uid"], e["generation"])], timeout=2.0))
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ready"
    assert body["elapsedSeconds"] < 2.0
    assert body["ready"] == [{
        "name": "default-maintenance",
        "uid": e["uid"],
        "generation": e["generation"],
        "observedGeneration": e["generation"],
        "phase": "Ready",
    }]


async def test_blocks_until_controller_reconciles(client, stub_client):
    uid, gen = await _publish(stub_client, "edge-nodes", maxUnavailable=9)

    async def reconcile_soon():
        await asyncio.sleep(0.15)
        await stub_client.post("/__control/reconcile", json={"names": ["edge-nodes"]})

    task = asyncio.create_task(reconcile_soon())
    started = time.monotonic()
    r = await client.post("/wait/ready", json=_payload([("edge-nodes", uid, gen)]))
    elapsed = time.monotonic() - started
    await task

    body = r.json()
    assert body["status"] == "ready", body
    assert elapsed >= 0.1  # 确实等过了调和发生，而不是立即返回
    assert body["rounds"] >= 2


async def test_batch_ready_requires_every_policy(client, stub_client):
    uid_a, gen_a = await _publish(stub_client, "default-maintenance", maxUnavailable=2)
    uid_b, gen_b = await _publish(stub_client, "edge-nodes", maxUnavailable=9)

    async def reconcile_in_turns():
        await asyncio.sleep(0.1)
        await stub_client.post("/__control/reconcile", json={"names": ["default-maintenance"]})
        await asyncio.sleep(0.2)
        await stub_client.post("/__control/reconcile", json={"names": ["edge-nodes"]})

    task = asyncio.create_task(reconcile_in_turns())
    started = time.monotonic()
    r = await client.post("/wait/ready", json=_payload(
        [("default-maintenance", uid_a, gen_a), ("edge-nodes", uid_b, gen_b)]))
    elapsed = time.monotonic() - started
    await task

    body = r.json()
    assert body["status"] == "ready", body
    # 第一份 0.1s 就绪但整批要等第二份 0.3s 就绪
    assert elapsed >= 0.25
    assert {p["name"] for p in body["ready"]} == {"default-maintenance", "edge-nodes"}


# ---------------------------------------------------------------- 超时路径
async def test_timeout_when_never_ready(client, stub_client):
    uid, gen = await _publish(stub_client, "edge-nodes", maxUnavailable=9)
    started = time.monotonic()
    r = await client.post("/wait/ready", json=_payload([("edge-nodes", uid, gen)], timeout=0.4))
    elapsed = time.monotonic() - started

    body = r.json()
    assert body["status"] == "timeout"
    assert 0.35 <= elapsed < 2.0  # 按自己的时限返回
    assert body["rounds"] >= 1
    assert body["pending"][0]["name"] == "edge-nodes"
    assert body["pending"][0]["targetGeneration"] == gen


async def test_timeout_even_when_cluster_never_responds(client, stub_client, readiness, monkeypatch):
    # 集群不回包：LIST 一直挂起，请求仍须按自己的 deadline 返回超时
    release = asyncio.Event()
    real_list = KubernetesClient.list_policies

    async def hanging_list(self, limit, cont=None):  # noqa: ANN001
        await release.wait()
        return await real_list(self, limit, cont)

    monkeypatch.setattr(KubernetesClient, "list_policies", hanging_list)

    view = await _storage(stub_client)
    e = _entry(view, "default-maintenance")
    started = time.monotonic()
    r = await client.post("/wait/ready", json=_payload(
        [("default-maintenance", e["uid"], e["generation"])], timeout=0.3))
    elapsed = time.monotonic() - started

    body = r.json()
    assert body["status"] == "timeout"
    assert elapsed < 2.0  # 没有被挂起的 LIST 拖住
    assert body["rounds"] == 0  # 没有任何一轮成功读到清单
    assert body["pending"][0]["name"] == "default-maintenance"

    # 清理：放行挂起的 LIST，等轮询循环自己退出（没人等就停止轮询）
    release.set()
    for _ in range(200):
        if not readiness.polling:
            break
        await asyncio.sleep(0.01)
    assert not readiness.polling


async def test_older_cluster_generation_is_pending_not_mismatch(client, stub_client):
    # 清单里的代次低于目标：发布还没被观测到，继续等而不是报错
    uid, gen = await _publish(stub_client, "edge-nodes", maxUnavailable=9)
    body = (await client.post("/wait/ready", json=_payload(
        [("edge-nodes", uid, gen + 1)], timeout=0.4))).json()
    assert body["status"] == "timeout"
    assert body["pending"][0]["currentGeneration"] == gen


# ---------------------------------------------------------------- 错配路径
async def test_missing_policy_fails_fast(client):
    started = time.monotonic()
    r = await client.post("/wait/ready", json=_payload(
        [("ghost-policy", "uid-x", 1)], timeout=10.0))
    elapsed = time.monotonic() - started

    body = r.json()
    assert body["status"] == "mismatch"
    assert elapsed < 2.0  # 立即指出，不等满时限
    m = body["mismatches"][0]
    assert m["name"] == "ghost-policy"
    assert m["reason"] == "missing"


async def test_uid_change_fails_fast(client, stub_client):
    view = await _storage(stub_client)
    e = _entry(view, "default-maintenance")
    old_uid, gen = e["uid"], e["generation"]

    # 删除后以同名重建（新 uid）——模拟对象被替换
    r = await stub_client.delete(f"{V1_BASE}/default-maintenance")
    assert r.status_code == 200
    seed = {
        "apiVersion": f"{config.CRD_GROUP}/v1beta1",
        "kind": "NodeMaintenancePolicy",
        "metadata": {"name": "default-maintenance"},
        "spec": {
            "drainTimeout": "45s",
            "maxUnavailable": 1,
            "nodeSelector": {"role": "worker"},
            "maintenanceWindow": "Sat 02:00-04:00",
        },
        "status": {"phase": "Ready"},
    }
    r = await stub_client.post("/__control/seed-v1beta1", json=seed)
    assert r.status_code == 200

    body = (await client.post("/wait/ready", json=_payload(
        [("default-maintenance", old_uid, gen)], timeout=10.0))).json()
    assert body["status"] == "mismatch"
    m = body["mismatches"][0]
    assert m["reason"] == "uid-changed"
    assert m["expectedUid"] == old_uid
    assert m["actualUid"] != old_uid


async def test_generation_exceeded_fails_fast(client, stub_client):
    uid, gen = await _publish(stub_client, "edge-nodes", maxUnavailable=9)
    # 等待期间又有别人改了一次 => 清单代次超过目标
    uid2, gen2 = await _publish(stub_client, "edge-nodes", maxUnavailable=10)
    assert uid2 == uid and gen2 == gen + 1

    body = (await client.post("/wait/ready", json=_payload(
        [("edge-nodes", uid, gen)], timeout=10.0))).json()
    assert body["status"] == "mismatch"
    m = body["mismatches"][0]
    assert m["reason"] == "generation-exceeded"
    assert m["targetGeneration"] == gen
    assert m["actualGeneration"] == gen2


async def test_mismatch_reports_each_offending_policy(client, stub_client):
    uid, gen = await _publish(stub_client, "edge-nodes", maxUnavailable=9)
    await _publish(stub_client, "edge-nodes", maxUnavailable=10)  # 推高代次
    body = (await client.post("/wait/ready", json=_payload([
        ("edge-nodes", uid, gen),          # 代次被超过
        ("ghost-policy", "uid-x", 1),      # 清单缺失
    ], timeout=10.0))).json()
    assert body["status"] == "mismatch"
    reasons = {m["name"]: m["reason"] for m in body["mismatches"]}
    assert reasons == {"edge-nodes": "generation-exceeded", "ghost-policy": "missing"}


# ------------------------------------------------------- 读失败与新鲜清单
async def test_list_failure_retried_within_deadline(client, stub_client, monkeypatch):
    uid, gen = await _publish(stub_client, "edge-nodes", maxUnavailable=9)
    state = {"n": 0}
    real_list = KubernetesClient.list_policies

    async def flaky_list(self, limit, cont=None):  # noqa: ANN001
        state["n"] += 1
        if state["n"] <= 3:
            raise ApiError(500, "injected list failure", "list")
        return await real_list(self, limit, cont)

    monkeypatch.setattr(KubernetesClient, "list_policies", flaky_list)

    async def reconcile_soon():
        await asyncio.sleep(0.1)
        await stub_client.post("/__control/reconcile", json={"names": ["edge-nodes"]})

    task = asyncio.create_task(reconcile_soon())
    r = await client.post("/wait/ready", json=_payload([("edge-nodes", uid, gen)]))
    await task

    body = r.json()
    assert body["status"] == "ready", body
    assert state["n"] > 3  # 读失败后在期限内重试，最终读到新清单


async def test_no_evaluation_without_fresh_manifest(client, stub_client, monkeypatch):
    # 对象本来就绪，但 LIST 一直失败 => 不沿用任何旧数据，按期限超时
    await stub_client.post("/__control/reconcile", json={"names": ["default-maintenance"]})
    view = await _storage(stub_client)
    e = _entry(view, "default-maintenance")

    async def always_fail(self, limit, cont=None):  # noqa: ANN001
        raise ApiError(500, "list down", "list")

    monkeypatch.setattr(KubernetesClient, "list_policies", always_fail)
    started = time.monotonic()
    r = await client.post("/wait/ready", json=_payload(
        [("default-maintenance", e["uid"], e["generation"])], timeout=0.4))
    elapsed = time.monotonic() - started

    body = r.json()
    assert body["status"] == "timeout"
    assert elapsed < 2.0
    assert body["rounds"] == 0


# ------------------------------------------------------- 并发与生命周期
async def test_concurrent_batches_share_single_flight_rounds(
    client, stub_client, monkeypatch
):
    uid_a1, gen_a1 = await _publish(stub_client, "default-maintenance", maxUnavailable=2)
    uid_a2, gen_a2 = await _publish(stub_client, "edge-nodes", maxUnavailable=9)
    uid_b1, gen_b1 = await _publish(stub_client, "database-keepers", maxUnavailable=4)

    # 统计清单查询轮次与峰值并发（每轮的第一页计数一次）
    state = {"inflight": 0, "peak": 0, "rounds": 0}
    real_list = KubernetesClient.list_policies

    async def spy_list(self, limit, cont=None):  # noqa: ANN001
        if cont:
            return await real_list(self, limit, cont)
        state["rounds"] += 1
        state["inflight"] += 1
        state["peak"] = max(state["peak"], state["inflight"])
        try:
            return await real_list(self, limit, cont)
        finally:
            state["inflight"] -= 1

    monkeypatch.setattr(KubernetesClient, "list_policies", spy_list)

    async def reconcile_later(names, delay):
        await asyncio.sleep(delay)
        await stub_client.post("/__control/reconcile", json={"names": names})

    tasks = [
        asyncio.create_task(reconcile_later(["default-maintenance", "edge-nodes"], 0.25)),
        asyncio.create_task(reconcile_later(["database-keepers"], 0.45)),
    ]
    t0 = time.monotonic()
    batch_a = client.post("/wait/ready", json=_payload(
        [("default-maintenance", uid_a1, gen_a1), ("edge-nodes", uid_a2, gen_a2)]))
    batch_b = client.post("/wait/ready", json=_payload(
        [("database-keepers", uid_b1, gen_b1)]))
    ra, rb = await asyncio.gather(batch_a, batch_b)
    elapsed = time.monotonic() - t0
    for t in tasks:
        await t

    assert ra.json()["status"] == "ready"
    assert rb.json()["status"] == "ready"
    # 同一时刻只有一轮清单查询（单 flight）
    assert state["peak"] == 1
    # 两批共用轮询：总轮次不超过 时长/间隔 + 余量（各自独立轮询会接近两倍）
    assert state["rounds"] <= elapsed / config.WAIT_POLL_INTERVAL_SECONDS + 3


async def test_new_request_skips_inflight_round(client, stub_client, monkeypatch):
    await stub_client.post("/__control/reconcile", json={"names": ["default-maintenance"]})
    view = await _storage(stub_client)
    dm = _entry(view, "default-maintenance")
    edge = _entry(view, "edge-nodes")

    first_call_entered = asyncio.Event()
    allow_first_return = asyncio.Event()
    calls = {"n": 0}
    real_list = KubernetesClient.list_policies

    async def gated_list(self, limit, cont=None):  # noqa: ANN001
        calls["n"] += 1
        if calls["n"] == 1:
            first_call_entered.set()
            await allow_first_return.wait()
        return await real_list(self, limit, cont)

    monkeypatch.setattr(KubernetesClient, "list_policies", gated_list)

    # A 等一个永远不会到的代次，让轮询持续进行
    slow = asyncio.create_task(client.post("/wait/ready", json=_payload(
        [("edge-nodes", edge["uid"], edge["generation"] + 10)], timeout=1.0)))
    await first_call_entered.wait()  # 第一轮清单查询已在进行中

    # B 在第一轮发起之后才到达，且目标已就绪
    fast = asyncio.create_task(client.post("/wait/ready", json=_payload(
        [("default-maintenance", dm["uid"], dm["generation"])], timeout=2.0)))
    await asyncio.sleep(0.05)
    allow_first_return.set()  # 放行第一轮

    r_fast = await fast
    assert r_fast.json()["status"] == "ready"
    # B 没有被到达前发起的第一轮判定：它等到第二轮（calls>=2）才就绪
    assert calls["n"] >= 2

    r_slow = await slow
    assert r_slow.json()["status"] == "timeout"


async def test_cancelled_waiter_does_not_affect_others(client, stub_client, readiness):
    uid, gen = await _publish(stub_client, "edge-nodes", maxUnavailable=9)
    view = await _storage(stub_client)
    dm = _entry(view, "default-maintenance")

    cancelled = asyncio.create_task(client.post("/wait/ready", json=_payload(
        [("default-maintenance", dm["uid"], dm["generation"] + 10)], timeout=5.0)))
    survivor = asyncio.create_task(client.post("/wait/ready", json=_payload(
        [("edge-nodes", uid, gen)], timeout=5.0)))
    await asyncio.sleep(0.1)
    assert readiness.active_waits == 2

    cancelled.cancel()  # 模拟一个请求断开/被取消
    with pytest.raises(asyncio.CancelledError):
        await cancelled

    # 另一个等待不受影响：调和后照常就绪
    await asyncio.sleep(0.05)
    await stub_client.post("/__control/reconcile", json={"names": ["edge-nodes"]})
    r = await survivor
    assert r.json()["status"] == "ready"

    # 没人等就停止轮询
    for _ in range(200):
        if not readiness.polling:
            break
        await asyncio.sleep(0.01)
    assert not readiness.polling
    assert readiness.active_waits == 0


# ---------------------------------------------------------------- 校验
async def test_validation_errors(client):
    # 空批次
    r = await client.post("/wait/ready", json={"timeoutSeconds": 5, "policies": []})
    assert r.status_code == 422
    # timeoutSeconds 必须为正
    r = await client.post("/wait/ready", json={
        "timeoutSeconds": 0,
        "policies": [{"name": "a", "uid": "u", "generation": 1}],
    })
    assert r.status_code == 422
    # generation 必须 >= 1
    r = await client.post("/wait/ready", json={
        "timeoutSeconds": 5,
        "policies": [{"name": "a", "uid": "u", "generation": 0}],
    })
    assert r.status_code == 422
    # 同批重名
    r = await client.post("/wait/ready", json={
        "timeoutSeconds": 5,
        "policies": [
            {"name": "a", "uid": "u", "generation": 1},
            {"name": "a", "uid": "u", "generation": 1},
        ],
    })
    assert r.status_code == 422
    # 超过等待时长上限
    r = await client.post("/wait/ready", json={
        "timeoutSeconds": config.WAIT_MAX_TIMEOUT_SECONDS + 1,
        "policies": [{"name": "a", "uid": "u", "generation": 1}],
    })
    assert r.status_code == 422


# ---------------------------------------------------------------- 共存
async def test_migrate_still_works_alongside_wait(client, stub_client):
    uid, gen = await _publish(stub_client, "edge-nodes", maxUnavailable=9)

    async def reconcile_soon():
        await asyncio.sleep(0.2)
        await stub_client.post("/__control/reconcile", json={"names": ["edge-nodes"]})

    task = asyncio.create_task(reconcile_soon())
    wait_resp, migrate_resp = await asyncio.gather(
        client.post("/wait/ready", json=_payload([("edge-nodes", uid, gen)])),
        client.post("/migrate"),
    )
    await task
    assert wait_resp.json()["status"] == "ready"
    assert migrate_resp.json()["status"] == "succeeded"
