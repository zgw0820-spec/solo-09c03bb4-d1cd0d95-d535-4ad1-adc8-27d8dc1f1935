"""指定版本就绪等待：发布脚本更新若干策略后，等待整批在 v1 清单中就绪。

判定依据（只用 Kubernetes v1 的同一份完整清单）：
  - 一轮 = 一次完整的分页 LIST 拿到的全量对象（name -> 对象），整批目标都
    用这一份清单判定，不跨轮次拼接；
  - 整批每份的 metadata.uid、metadata.generation 都与提交值一致，且
    status.phase == "Ready"、status.observedGeneration == 目标代 => 整批就绪；
  - 清单缺了指定策略 / uid 变了 / generation 超过目标代 => 立即失败并指出是哪份；
  - 某轮 LIST 失败 => 本轮不作任何判定（不沿用旧清单），期限内下一轮重新读。

并发模型：
  - 单实例同一时刻只进行一轮清单查询，结果给所有已到达的等待请求共用；
  - 轮次带序号，请求只参与"自己到达之后才发起"的轮次，不采用到达前发起的查询；
  - 每个请求按自己的 deadline 返回（即使集群一直不回包，也按时返回超时）；
  - 某个请求断开/取消只注销自己，不影响其他等待；没有等待者时轮询停止。
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from . import config
from .k8s import ApiError, KubernetesClient

logger = logging.getLogger("migrator.waiter")

READY_PHASE = "Ready"
REASON_MISSING = "missing"
REASON_UID_CHANGED = "uid-changed"
REASON_GENERATION_EXCEEDED = "generation-exceeded"


class ClientDisconnected(Exception):
    """等待期间客户端断开：结果无人接收，只需把自己从等待集合注销。"""


@dataclass(frozen=True)
class PolicyTarget:
    """发布脚本提交的一份策略版本坐标。"""

    name: str
    uid: str
    generation: int


def evaluate_targets(
    targets: list[PolicyTarget] | tuple[PolicyTarget, ...],
    manifest: dict[str, dict],
) -> tuple[str, list[dict], list[dict], list[dict]]:
    """用同一份完整清单判定整批目标。

    返回 (outcome, mismatches, pending, ready)，outcome ∈ ready|mismatch|waiting。
    每份策略按 缺失 -> UID 变化 -> 代次超过 -> 就绪性 的顺序取第一个命中的结论；
    代次低于目标不算错配（发布可能还没被清单观测到），继续等待。
    """
    mismatches: list[dict] = []
    pending: list[dict] = []
    ready: list[dict] = []
    for t in targets:
        obj = manifest.get(t.name)
        if obj is None:
            mismatches.append({
                "name": t.name,
                "reason": REASON_MISSING,
                "detail": "完整清单中不存在该策略（已删除或从未创建）",
            })
            continue
        meta = obj.get("metadata") or {}
        status = obj.get("status") or {}
        actual_uid = meta.get("uid")
        if actual_uid != t.uid:
            mismatches.append({
                "name": t.name,
                "reason": REASON_UID_CHANGED,
                "expectedUid": t.uid,
                "actualUid": actual_uid,
                "detail": "UID 与提交值不一致，对象已被删除重建，等待的旧对象永远不会就绪",
            })
            continue
        actual_gen = meta.get("generation")
        if isinstance(actual_gen, int) and actual_gen > t.generation:
            mismatches.append({
                "name": t.name,
                "reason": REASON_GENERATION_EXCEEDED,
                "targetGeneration": t.generation,
                "actualGeneration": actual_gen,
                "detail": "清单中的代次已超过目标代，目标版本永远不会成为当前版本",
            })
            continue
        observed = status.get("observedGeneration")
        phase = status.get("phase")
        if actual_gen == t.generation and observed == t.generation and phase == READY_PHASE:
            ready.append({
                "name": t.name,
                "uid": actual_uid,
                "generation": actual_gen,
                "observedGeneration": observed,
                "phase": phase,
            })
            continue
        pending.append({
            "name": t.name,
            "targetGeneration": t.generation,
            "currentGeneration": actual_gen,
            "observedGeneration": observed,
            "phase": phase,
        })
    if mismatches:
        return "mismatch", mismatches, pending, ready
    if pending:
        return "waiting", [], pending, ready
    return "ready", [], [], ready


@dataclass
class _Waiter:
    targets: tuple[PolicyTarget, ...]
    timeout: float
    started: float
    deadline: float
    registered_seq: int = 0  # 注册时最近一轮已发起的轮次序号
    rounds: int = 0          # 实际参与判定的轮数
    pending: list[dict] = field(default_factory=list)  # 最近一轮判定的未就绪明细
    result: dict | None = None
    event: asyncio.Event = field(default_factory=asyncio.Event)


class ReadinessWaiter:
    """就绪等待协调器：单 flight 轮询 + 每个请求独立的 deadline。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._waiters: list[_Waiter] = []
        self._poll_task: asyncio.Task | None = None
        self._round_seq = 0
        self.rounds_total = 0
        # 最后一个等待者注销时置位，唤醒轮询循环及时退出（没人等就停止轮询）
        self._wake = asyncio.Event()

    # ------------------------------------------------------------- 观测
    @property
    def active_waits(self) -> int:
        return len(self._waiters)

    @property
    def polling(self) -> bool:
        return self._poll_task is not None and not self._poll_task.done()

    def status(self) -> dict:
        return {
            "activeWaits": self.active_waits,
            "polling": self.polling,
            "roundSeq": self._round_seq,
            "roundsTotal": self.rounds_total,
        }

    # --------------------------------------------------------- 等待入口
    async def wait_for_batch(
        self,
        targets: list[PolicyTarget],
        timeout_seconds: float,
        is_disconnected: Callable[[], Awaitable[bool]] | None = None,
    ) -> dict:
        """阻塞等待整批目标就绪、错配或到期；客户端断开时抛 ClientDisconnected。"""
        started = time.monotonic()
        waiter = _Waiter(
            targets=tuple(targets),
            timeout=timeout_seconds,
            started=started,
            deadline=started + timeout_seconds,
        )
        async with self._lock:
            # 只参与"到达之后才发起"的轮次：进行中的轮次对本请求不可见
            waiter.registered_seq = self._round_seq
            self._waiters.append(waiter)
            # 唤醒轮询循环：若它正睡在间隔里，立刻为本批新等待发起新一轮
            # （新轮次在注册之后才发起，不违反"不采用到达前发起的查询"）
            self._wake.set()
            self._ensure_polling_locked()
        try:
            remaining = max(waiter.deadline - time.monotonic(), 0.0)
            wait_event = asyncio.create_task(waiter.event.wait())
            tasks: set[asyncio.Task] = {wait_event}
            disconnect_watch = None
            if is_disconnected is not None:
                disconnect_watch = asyncio.create_task(
                    self._watch_disconnect(is_disconnected)
                )
                tasks.add(disconnect_watch)
            try:
                done, _ = await asyncio.wait(
                    tasks, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
                )
                if wait_event in done and waiter.result is not None:
                    return waiter.result
                if disconnect_watch is not None and disconnect_watch in done:
                    logger.info(
                        "client disconnected while waiting for %s; dropping wait",
                        [t.name for t in waiter.targets],
                    )
                    raise ClientDisconnected
                # 自己的时限到了：即使集群一直没回包，也按自己的 deadline 返回
                return self._timeout_result(waiter)
            finally:
                for task in tasks:
                    task.cancel()
        finally:
            # 断开/取消/超时/完成都只注销自己，不影响其他等待者
            async with self._lock:
                if waiter in self._waiters:
                    self._waiters.remove(waiter)
                if not self._waiters:
                    self._wake.set()  # 没人等了：唤醒轮询循环及时停止

    @staticmethod
    async def _watch_disconnect(
        is_disconnected: Callable[[], Awaitable[bool]],
    ) -> None:
        # is_disconnected() 在客户端断开前一直阻塞（uvicorn 收到 http.disconnect
        # 才返回 True）；返回 False 说明收到的是其他消息，继续等。
        while not await is_disconnected():
            await asyncio.sleep(0.1)

    def _ensure_polling_locked(self) -> None:
        if self._poll_task is None or self._poll_task.done():
            self._poll_task = asyncio.create_task(self._poll_loop())

    # --------------------------------------------------------- 轮询循环
    async def _poll_loop(self) -> None:
        """单 flight 轮询：同一时刻只有一轮清单查询；没人等就退出。"""
        while True:
            async with self._lock:
                if not self._waiters:
                    self._poll_task = None
                    return
                self._round_seq += 1
                seq = self._round_seq
                self.rounds_total += 1
                self._wake.clear()
            try:
                manifest = await self._fetch_manifest()
            except Exception:  # noqa: BLE001 - 非预期错误也不让轮询循环死掉
                logger.exception("unexpected error fetching manifest")
                manifest = None
            async with self._lock:
                for waiter in list(self._waiters):
                    if waiter.registered_seq >= seq:
                        continue  # 该请求到达时本轮已发起：不采用本轮清单
                    if manifest is None:
                        continue  # 本轮读取失败：不沿用旧清单，期限内等下一轮
                    waiter.rounds += 1
                    try:
                        outcome, mismatches, pending, ready = evaluate_targets(
                            waiter.targets, manifest
                        )
                    except Exception:  # noqa: BLE001 - 单份判定异常不拖垮整轮
                        logger.exception(
                            "evaluation failed for %s",
                            [t.name for t in waiter.targets],
                        )
                        continue
                    if outcome == "waiting":
                        waiter.pending = pending
                        continue
                    waiter.result = {
                        "status": outcome,
                        "timeoutSeconds": waiter.timeout,
                        "elapsedSeconds": round(time.monotonic() - waiter.started, 3),
                        "rounds": waiter.rounds,
                        "ready": ready,
                        **({"mismatches": mismatches} if mismatches else {}),
                        **({"pending": pending} if pending else {}),
                    }
                    waiter.event.set()
                    self._waiters.remove(waiter)
            # 轮询间隔可被"没人等了"唤醒，及时停止；否则睡到下一个间隔
            try:
                await asyncio.wait_for(
                    self._wake.wait(), timeout=config.WAIT_POLL_INTERVAL_SECONDS
                )
            except asyncio.TimeoutError:
                pass

    async def _fetch_manifest(self) -> dict[str, dict] | None:
        """抓一份完整的 v1 清单（翻页到底）；读失败返回 None，本轮不判定。"""
        try:
            async with KubernetesClient() as client:
                manifest: dict[str, dict] = {}
                cont: str | None = None
                while True:
                    page = await client.list_policies(limit=config.PAGE_LIMIT, cont=cont)
                    for obj in page.get("items", []):
                        name = (obj.get("metadata") or {}).get("name")
                        if name:
                            manifest[name] = obj
                    cont = page.get("continue")
                    if not cont:
                        return manifest
        except ApiError as exc:
            logger.warning(
                "manifest list failed (status=%s), will retry within deadline: %s",
                exc.status, exc.message,
            )
            return None

    # ------------------------------------------------------------- 结果
    @staticmethod
    def _timeout_result(waiter: _Waiter) -> dict:
        # pending 是最近一次成功判定时的未就绪明细；从未读到清单则列出全部目标
        pending = waiter.pending or [
            {
                "name": t.name,
                "targetGeneration": t.generation,
                "detail": "等待期限内没有成功读到任何一轮清单",
            }
            for t in waiter.targets
        ]
        return {
            "status": "timeout",
            "timeoutSeconds": waiter.timeout,
            "elapsedSeconds": round(time.monotonic() - waiter.started, 3),
            "rounds": waiter.rounds,
            "pending": pending,
            "hint": "期限内整批未同时就绪；确认控制器与集群状态后可重新发起等待",
        }
