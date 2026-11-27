"""FastAPI 服务入口。

端点：
  GET  /healthz       健康检查
  POST /migrate       执行一次节点维护策略存储版本改存（同步返回完整报告）
  GET  /migrate/last  查看最近一次迁移报告（供运维排查/重跑确认）
  POST /wait/ready    等待整批策略的指定 (uid, generation) 版本同时就绪
  GET  /wait/status   查看就绪等待的轮询状态（等待数/是否在轮询/轮次序号）
"""
from __future__ import annotations

import asyncio
import logging

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from . import config
from .k8s import KubernetesClient
from .migrator import run_migration
from .waiter import ClientDisconnected, PolicyTarget, ReadinessWaiter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("migrator.api")

app = FastAPI(
    title="node-maintenance-policy storage-version migrator",
    version="1.1.0",
    description=(
        "把集群级自定义资源 NodeMaintenancePolicy 残留的 v1beta1 存储对象，"
        "通过 v1 API 读-写回，让 apiserver 按固定存储版本 v1 重新落盘；"
        "并为发布脚本提供指定版本整批就绪等待。"
    ),
)

# 同一进程内不允许并发迁移（真实部署通常单副本 + leader 选举）
_migration_lock = asyncio.Lock()
_last_report: dict | None = None

# 就绪等待协调器：单 flight 轮询，进程内所有并发等待请求共享
readiness = ReadinessWaiter()


class PolicyVersion(BaseModel):
    """发布脚本提交的一份策略版本坐标。"""

    name: str = Field(min_length=1, max_length=253)
    uid: str = Field(min_length=1)
    generation: int = Field(ge=1)


class WaitReadyRequest(BaseModel):
    """整批等待请求：整批共用同一个等待时长。"""

    timeoutSeconds: float = Field(gt=0, description="整批等待时长（秒）")
    policies: list[PolicyVersion] = Field(min_length=1, max_length=200)


@app.get("/healthz")
async def healthz() -> dict:
    return {"status": "ok", "kubernetesApi": config.KUBERNETES_API_URL}


@app.post("/migrate")
async def migrate() -> dict:
    global _last_report
    if _migration_lock.locked():
        raise HTTPException(
            status_code=409,
            detail="another migration is in progress; wait for it to finish",
        )
    async with _migration_lock:
        async with KubernetesClient() as client:
            report = await run_migration(client)
    _last_report = report
    # 业务失败仍返回 200 + status=failed（报告里带出错处），便于运维脚本解析；
    # 仅前置条件/遍历类问题在报告 error 中说明，不抛 5xx。
    return report


@app.get("/migrate/last")
async def last_migration() -> dict:
    if _last_report is None:
        raise HTTPException(status_code=404, detail="no migration has run yet")
    return _last_report


@app.post("/wait/ready")
async def wait_ready(request: Request, payload: WaitReadyRequest) -> dict:
    """等待整批策略的指定版本同时就绪。

    判定只用 Kubernetes v1 的同一份完整清单：整批 uid/generation 与提交值
    一致且各自 phase=Ready、observedGeneration 等于目标代才返回 ready；
    清单缺策略 / uid 变了 / 代次超过目标 => 立即返回 mismatch 并指出哪份；
    期限内未收敛 => 按自己的时限返回 timeout。
    """
    if payload.timeoutSeconds > config.WAIT_MAX_TIMEOUT_SECONDS:
        raise HTTPException(
            status_code=422,
            detail=f"timeoutSeconds 超过上限 {config.WAIT_MAX_TIMEOUT_SECONDS}",
        )
    names = [p.name for p in payload.policies]
    if len(set(names)) != len(names):
        raise HTTPException(status_code=422, detail="同一批内策略名重复")
    targets = [
        PolicyTarget(name=p.name, uid=p.uid, generation=p.generation)
        for p in payload.policies
    ]
    try:
        return await readiness.wait_for_batch(
            targets,
            payload.timeoutSeconds,
            is_disconnected=request.is_disconnected,
        )
    except ClientDisconnected:
        # 客户端已断开：响应无人接收；该等待已注销，不影响其他等待
        return {"status": "client-disconnected"}


@app.get("/wait/status")
async def wait_status() -> dict:
    return readiness.status()
