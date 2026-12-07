"""弱网可靠传输：服务端响应缓冲 + 序列号事件 + 断线重放 / 分片轮询拉取。

问题背景
--------
反代 → Google 的链路是好的，Google 的回复能完整到达反代；坏的是**前端 → 反代**这一段
（延迟抖动、丢包、连接中断）。原实现把上游的读取与前端连接绑死：
  - 前端连接一断，`fastapi_request.is_disconnected()` 变真，上游调用/重试被主动放弃；
  - 已经产出的增量只存在于那条 TCP 连接里，断了就永远找不回来，前端只能整轮重发
    （重新烧一次上游配额，且长回复在弱网下几乎不可能一次跑完）。

方案（响应缓冲、断线续传与有界等待）
--------------------------------------
1. **响应落缓冲**：每个请求在服务端建一个缓冲区，上游产出的每个 SSE 帧按到达顺序
   追加进去并分配**单调递增的序列号 seq**。上游的读取由一个**后台任务**驱动，
   与前端连接解耦，前端中断后仍接收并保存；任务受总时限和控制台手动停止约束。
2. **稳定请求 ID**：缓冲区的 id 优先取客户端请求头（X-Request-Id / Idempotency-Key），
   否则由「API Key + 请求体」哈希而来，因此**同一请求重发即命中同一缓冲区**。
3. **断线续传**：
   - SSE 路径：每帧前带 `id: <seq>`，重连时用 `Last-Event-ID` 或 `?resume_from=` 续取；
   - 轮询路径：`GET /v1/resumable/{stream_id}?from=<seq>&limit=&wait=` 拿一段分片（短连接，天生抗抖动），
     响应里带 `next` 游标与 `done` 标志，客户端按 seq 去重、按 done 判完成。
4. **幂等重放**：普通前端（酒馆等）在网络失败后会原样重发同一请求。此时若缓冲区里
   那次回复**还没被完整交付过**，就直接从 seq=0 重放已缓冲内容并继续跟随上游，
   **不再打一次 Google**；已经完整交付过的，才当成一次新生成。
5. **生命周期与容量**：缓冲区在完成后保留 `resumable_ttl_seconds`，总数超过
   `resumable_max_streams` 时淘汰最旧的已完成缓冲；所有状态变更在锁/条件变量下进行。
6. **有界等待**：后台生成受整轮总时限约束，重连不重置计时；超时写入错误与终止帧。
   下游注释保活不写入缓冲、不占事件序号，也不延长生成时限。

为什么这能满足「Google 的回复到了反代，前端就一定能拿到完整一致的回复」
-----------------------------------------------------------------------
回复的权威副本在服务端缓冲区里，且是**带序号的有序事件流**；前端连接只是这份副本的
一个游标读者。抖动 → 读者慢一点，数据仍在缓冲里等它；断线 → 换一条连接从 `next`
继续读，语义上等价于文件断点续传；前端整轮重发 → 命中同一缓冲区，得到同一份内容而
不是新的一次生成。因此最终交付的内容与服务端收到的内容逐字节一致。
"""

import asyncio
import hashlib
import json
import math
import time
import uuid
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

import config as app_config
from runtime_state import app_state

# 终止帧：与 OpenAI 流一致，客户端见到它即可判定「本轮完整结束」
DONE_FRAME = "data: [DONE]\n\n"
MAX_BUFFER_BYTES = 64 * 1024 * 1024
HEARTBEAT_INTERVAL_SECONDS = 15.0
WAIT_LOG_INTERVAL_SECONDS = 60.0


class ResumableTimeoutError(TimeoutError):
    """后台生成超过整轮时限。"""


def parse_upstream_timeout_seconds(value: Any) -> Optional[float]:
    if isinstance(value, bool):
        return None
    try:
        seconds = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return seconds if math.isfinite(seconds) and seconds > 0 else None


def upstream_timeout_seconds() -> float:
    """无效配置使用安全默认值，避免无限等待。"""
    return parse_upstream_timeout_seconds(_setting("resumable_upstream_timeout_seconds")) or 900.0


def _setting(key: str) -> Any:
    try:
        return app_state.get_setting(key, app_config.DEFAULT_SETTINGS.get(key))
    except Exception:
        return app_config.DEFAULT_SETTINGS.get(key)


def is_enabled() -> bool:
    return bool(_setting("resumable_enabled"))


def ttl_seconds() -> float:
    try:
        return max(30.0, float(_setting("resumable_ttl_seconds")))
    except (TypeError, ValueError):
        return float(app_config.DEFAULT_SETTINGS["resumable_ttl_seconds"])


def max_streams() -> int:
    try:
        return max(1, int(_setting("resumable_max_streams")))
    except (TypeError, ValueError):
        return int(app_config.DEFAULT_SETTINGS["resumable_max_streams"])


def compute_stream_id(headers: Any, api_key: str, fingerprint: str) -> Tuple[str, str]:
    """决定这次请求的缓冲区 ID。返回 (id, 来源说明)。

    优先用客户端显式给的幂等键——聪明的客户端可以自己控制"哪两次请求算同一次"；
    没有就用「API Key + 请求体」哈希，让**原样重发**天然命中同一缓冲区。
    """
    for h in ("x-resume-id", "x-request-id", "x-idempotency-key", "idempotency-key"):
        try:
            v = (headers.get(h) or "").strip()
        except Exception:
            v = ""
        if v:
            # 幂等键只做“同一用户 + 同一请求体”之内的显式身份：混入 API Key 与请求指纹，
            # 避免不同用户复用同一键值时串缓冲（A 的回复被 B 读到），也避免同一键配不同
            # 请求体时误重放。客户端原样重发（同键 + 同体）仍稳定命中同一缓冲。
            digest = hashlib.sha256(f"{api_key}\x00{v}\x00{fingerprint}".encode("utf-8")).hexdigest()[:32]
            return f"cid-{digest}", f"客户端请求头 {h}"
    digest = hashlib.sha256(f"{api_key}\x00{fingerprint}".encode("utf-8")).hexdigest()[:32]
    return f"req-{digest}", "请求体指纹"


def is_keepalive_frame(text: str) -> bool:
    """注释及假流式保活不进入缓冲，也不占用续传序号。"""
    text = (text or "").lstrip()
    return not text or text.startswith(":") or '"chatcmpl-keepalive"' in text


def is_error_frame(text: str) -> bool:
    """识别标准错误帧及旧版 Cookie 通道的错误提示。"""
    text = (text or "").strip()
    if not text.startswith("data:"):
        return False
    try:
        data = json.loads(text[len("data:"):].strip())
    except (ValueError, TypeError):
        return False
    if not isinstance(data, dict):
        return False
    if "error" in data and not data.get("choices"):
        return True
    for choice in data.get("choices") or []:
        content = (choice.get("delta") or {}).get("content") or ""
        if isinstance(content, str) and any(
            tag in content for tag in ("[Studio 错误]", "[Studio API 错误]", "[Studio 权限错误]", "[Studio 提示] 上游")
        ):
            return True
    return False


def is_real_output_frame(text: str) -> bool:
    """只有正文、思考或工具调用才算有效产出，角色及保活帧不算。"""
    text = (text or "").strip()
    if not text.startswith("data:") or is_error_frame(text):
        return False
    try:
        data = json.loads(text[len("data:"):].strip())
    except (ValueError, TypeError):
        return False
    if not isinstance(data, dict):
        return False
    return any(
        any((choice.get("delta") or {}).get(key) for key in ("content", "reasoning_content", "tool_calls"))
        for choice in data.get("choices") or []
    )


def make_keepalive_sse(model: str) -> str:
    """假流式客户端的空数据保活，仅发送给当前读者。"""
    data = {
        "id": "chatcmpl-keepalive", "object": "chat.completion.chunk",
        "created": int(time.time()), "model": model or "unknown",
        "choices": [{"delta": {"content": ""}, "index": 0, "finish_reason": None}],
    }
    return f"data: {json.dumps(data, ensure_ascii=False)}\n\n"


class ResumableBuffer:
    """一次回复的服务端权威副本（有序、带序号、可多次读取）。"""

    def __init__(self, stream_id: str, model: str = "", kind: str = "stream"):
        self.id = stream_id
        self.model = model
        self.kind = kind                      # stream | json
        self.created_at = time.time()
        self.finished_at: Optional[float] = None
        self.last_access = self.created_at
        self.status = "running"               # running | done | error
        self.error: Optional[str] = None
        self.events: List[str] = []           # SSE 帧，下标即 seq
        self.payload: Optional[dict] = None   # 非流式：完整 JSON 响应体
        self.status_code: int = 200
        self.fully_delivered = False          # 是否已有读者完整读到终止帧
        self.delivered_at: Optional[float] = None
        self.has_model_output = False
        self.saw_midstream_error = False
        self.byte_size = 0
        self.readers = 0
        self._cond = asyncio.Condition()
        self._timeout_seconds = upstream_timeout_seconds()
        self._started_at = time.monotonic()
        self._deadline = self._started_at + self._timeout_seconds
        self._finished_monotonic: Optional[float] = None
        self._last_event_at: Optional[float] = None
        self._last_wait_log_at = self._started_at
        # 请求指纹可以复用，轮次用于区分重试后新建的生成任务。
        self.attempt_id = uuid.uuid4().hex[:8]
        self.phase = "等待上游响应"
        self._pump_task: Optional[asyncio.Task] = None

    def remaining_timeout(self) -> float:
        """整个生成共用截止时间，不因续传或保活而延期。"""
        return max(0.0, self._deadline - time.monotonic())

    def enter_reader(self) -> None:
        self.readers += 1

    def leave_reader(self) -> None:
        self.readers = max(0, self.readers - 1)

    def log_lifecycle(self, event: str, detail: str = "") -> None:
        """仅记录生命周期元数据，不输出凭据、请求体或模型回复。"""
        now = time.monotonic()
        elapsed = (self._finished_monotonic or now) - self._started_at
        status = {"running": "进行中", "done": "已完成", "error": "已失败"}[self.status]
        mode = "流式" if self.kind == "stream" else "非流式"
        remaining = self.remaining_timeout() if not self.done else 0.0
        fields = (f"轮次={self.attempt_id} | 模式={mode} | 阶段={self.phase} | 状态={status}"
                  f" | 已用={elapsed:.1f}秒 | 剩余={remaining:.1f}秒 | 事件={self.next_seq}"
                  f" | 读者={self.readers}")
        if not self.done:
            fields += f" | 无事件={now - (self._last_event_at or self._started_at):.1f}秒"
        try:
            print(f"[{event}] {self.id} | {fields}" + (f" | {detail}" if detail else ""))
        except (OSError, UnicodeError):
            # 终端关闭或编码不兼容时，诊断日志不能中断请求生命周期。
            pass

    def log_wait_if_due(self) -> None:
        """长时间无数据时至多每分钟提示一次，不为每个保活刷日志。"""
        now = time.monotonic()
        if (not self.done
                and now - self._last_wait_log_at >= WAIT_LOG_INTERVAL_SECONDS
                and now - (self._last_event_at or self._started_at) >= WAIT_LOG_INTERVAL_SECONDS):
            self._last_wait_log_at = now
            self.log_lifecycle("上游等待", "尚未收到新数据；下游保活不计作上游事件")

    async def fail(self, message: str, code: int = 504, error_type: str = "timeout") -> bool:
        """原子结束缓冲并唤醒读者；取消泵但不等待可能失去响应的上游。"""
        async with self._cond:
            if self.done:
                return False
            if error_type == "cancelled":
                self.phase = DetachedRequest.MANUAL_STOP_PHASE
            error = {"error": {"message": message, "type": error_type, "code": code}}
            if self.kind == "stream":
                self._append_frame(frame_with_id(len(self.events), f"data: {json.dumps(error, ensure_ascii=False)}\n\n"))
                self._append_frame(frame_with_id(len(self.events), DONE_FRAME))
            else:
                self.payload = error
                self.byte_size = len(json.dumps(error, ensure_ascii=False).encode("utf-8", errors="replace"))
            self.status = "error"
            self.error = message
            self.status_code = code
            self.finished_at = time.time()
            self._finished_monotonic = time.monotonic()
            self._cond.notify_all()
        event = "上游超时" if code == 504 else "请求失败"
        self.log_lifecycle(event, f"HTTP {code}；错误类型={error_type}；缓冲已结束并唤醒等待者")
        task = self._pump_task
        if task and task is not asyncio.current_task() and not task.done():
            task.cancel()
        return True

    async def expire_if_stalled(self, *, timed_out: bool = False) -> bool:
        if self.done or (not timed_out and self.remaining_timeout() > 0):
            return False
        message = f"上游生成或读取超时（整轮总时限 {self._timeout_seconds:g} 秒），本轮已结束，请重试。"
        expired = await self.fail(message)
        return expired

    async def await_upstream(self, operation):
        """约束上游建流、读取及非流式调用，使用同一个截止时间。"""
        try:
            result = await asyncio.wait_for(operation, self.remaining_timeout())
        except asyncio.TimeoutError:
            # 底层读取可能先于整轮截止时间超时，计时器也可能按系统时钟精度提前唤醒。
            await self.expire_if_stalled(timed_out=True)
            raise ResumableTimeoutError(self.error or "上游生成已结束。") from None
        if await self.expire_if_stalled() or self.status == "error":
            raise ResumableTimeoutError(self.error or "上游生成已结束。")
        return result

    # ---------- 写入端（后台泵任务持有） ----------

    def _append_frame(self, frame: str) -> None:
        self.events.append(frame)
        self.byte_size += len(frame.encode("utf-8", errors="replace"))

    async def append(self, frame: str, is_model_output: bool = False) -> int:
        async with self._cond:
            if self.done:
                return -1
            if is_model_output:
                self.has_model_output = True
            self._append_frame(frame)
            self._last_event_at = time.monotonic()
            self._cond.notify_all()
            return len(self.events) - 1

    async def finish(self, status: str = "done", error: Optional[str] = None,
                     payload: Optional[dict] = None, status_code: Optional[int] = None) -> None:
        async with self._cond:
            if self.done:
                return
            self.status = status
            self.error = error
            if payload is not None:
                self.payload = payload
                self.byte_size = len(json.dumps(payload, ensure_ascii=False).encode("utf-8", errors="replace"))
            if status_code is not None:
                self.status_code = status_code
            self.finished_at = time.time()
            self._finished_monotonic = time.monotonic()
            self._cond.notify_all()
        self.log_lifecycle("响应落缓冲", f"HTTP {self.status_code}；仅表示代理接收结束，不代表客户端已显示")

    # ---------- 读取端（可以有多个、可以中途离开再回来） ----------

    @property
    def next_seq(self) -> int:
        return len(self.events)

    @property
    def done(self) -> bool:
        return self.status != "running"

    def snapshot(self, start: int, limit: int) -> List[str]:
        start = max(0, start)
        return self.events[start:start + max(1, limit)]

    async def wait_for(self, seq: int, timeout: float) -> None:
        """等到出现 seq 号事件或本轮结束（或超时）。"""
        if timeout <= 0:
            return
        deadline = time.monotonic() + timeout
        while True:
            await self.expire_if_stalled()
            async with self._cond:
                if len(self.events) > seq or self.done:
                    return
                remain = min(deadline - time.monotonic(), self.remaining_timeout())
                if remain <= 0:
                    break
                try:
                    # 获取锁、等待和取消时重新持锁都在同一任务内完成。
                    # 子任务等待会让断线取消与其他读者的持锁区交错。
                    async with asyncio.timeout(remain):
                        await self._cond.wait()
                except asyncio.TimeoutError:
                    pass
        await self.expire_if_stalled()

    async def iter_from(self, seq: int = 0) -> AsyncIterator[Tuple[int, str]]:
        """从 seq 开始跟随读取，直到本轮结束且读完所有事件。"""
        i = max(0, seq)
        self.enter_reader()
        try:
            while True:
                await self.expire_if_stalled()
                async with self._cond:
                    if len(self.events) <= i and not self.done:
                        try:
                            async with asyncio.timeout(self.remaining_timeout()):
                                await self._cond.wait()
                        except asyncio.TimeoutError:
                            pass
                        continue
                    if len(self.events) <= i:
                        break                     # 已结束且无新事件
                    frame = self.events[i]
                self.last_access = time.time()
                yield i, frame
                i += 1
        finally:
            self.leave_reader()

    def mark_delivered(self) -> None:
        """读者已把终止帧交付出去：下一次同指纹请求应视为新生成，而不是重放。"""
        self.fully_delivered = True
        self.last_access = time.time()
        if self.delivered_at is None:
            self.delivered_at = self.last_access

    def meta(self) -> dict:
        return {
            "id": self.id,
            "attempt_id": self.attempt_id,
            "model": self.model,
            "kind": self.kind,
            "status": self.status,
            "status_code": self.status_code,
            "phase": self.phase,
            "error": self.error,
            "events": len(self.events),
            "bytes": self.byte_size,
            "next": len(self.events),
            "done": self.done,
            "fully_delivered": self.fully_delivered,
            "has_model_output": self.has_model_output,
            "readers": self.readers,
            "created_at": self.created_at,
            "finished_at": self.finished_at,
            "age_seconds": round(time.time() - self.created_at, 1),
            "elapsed_seconds": round((self._finished_monotonic or time.monotonic()) - self._started_at, 1),
        }


class ResumableStore:
    """缓冲区登记处：并发安全、带 TTL 与容量上限。"""

    def __init__(self):
        self._buffers: Dict[str, ResumableBuffer] = {}
        self._lock = asyncio.Lock()
        self._pumps: Dict[str, asyncio.Task] = {}

    async def get(self, stream_id: str) -> Optional[ResumableBuffer]:
        async with self._lock:
            buf = self._buffers.get(stream_id)
            if buf:
                await buf.expire_if_stalled()
                buf.last_access = time.time()
            return buf

    async def create(self, stream_id: str, model: str = "", kind: str = "stream") -> ResumableBuffer:
        async with self._lock:
            await self._drop_locked(stream_id)
            buf = ResumableBuffer(stream_id, model=model, kind=kind)
            self._buffers[stream_id] = buf
            await self._evict_locked()
            return buf

    async def create_if_absent(self, stream_id: str, model: str = "",
                               kind: str = "stream", resume_from: int = 0) -> Tuple[ResumableBuffer, bool]:
        """原子地「占位建缓冲」。返回 (缓冲区, 是否是本次新建的)。

        `get` → 调上游 → `create` 三步之间有竞态窗口：并发的同一请求会各打一次上游，
        后建的缓冲还会把先建的覆盖掉（孤儿泵任务停机时也取消不到）。这里把「查 + 建」
        放进同一把锁：只有拿到 is_new=True 的那个请求去调上游，其余请求直接跟读同一份缓冲。
        """
        async with self._lock:
            buf = self._buffers.get(stream_id)
            if buf is not None:
                await buf.expire_if_stalled()
                resume_failed_stream = (
                    kind == buf.kind == "stream" and buf.saw_midstream_error
                    and buf.has_model_output and 0 < resume_from < buf.next_seq
                )
                if (buf.kind != kind or buf.fully_delivered or (buf.status == "error" and not resume_failed_stream)
                        or (buf.done and buf.kind == "stream" and not buf.has_model_output)):
                    await self._drop_locked(stream_id)
                    buf = None
            if buf is not None:
                buf.last_access = time.time()
                return buf, False
            buf = ResumableBuffer(stream_id, model=model, kind=kind)
            self._buffers[stream_id] = buf
            await self._evict_locked()
            return buf, True

    async def _drop_locked(self, stream_id: str) -> bool:
        buf = self._buffers.pop(stream_id, None)
        if buf and not buf.done:
            await buf.fail("后台任务已撤销，请重试。", 503, "upstream_error")
        task = self._pumps.pop(stream_id, None)
        if task and task is not asyncio.current_task() and not task.done():
            task.cancel()
        return buf is not None

    async def drop(self, stream_id: str, expected: Optional[ResumableBuffer] = None) -> bool:
        async with self._lock:
            if expected is not None and self._buffers.get(stream_id) is not expected:
                return False
            return await self._drop_locked(stream_id)

    async def list_meta(self) -> List[dict]:
        async with self._lock:
            return [b.meta() for b in sorted(self._buffers.values(),
                                             key=lambda x: x.created_at, reverse=True)]

    async def cancel(self, stream_id: str, attempt_id: str) -> str:
        """只停止指定轮次，过期页面不能误停同指纹的新任务。"""
        async with self._lock:
            buf = self._buffers.get(stream_id)
            if buf is None:
                return "missing"
            if buf.attempt_id != attempt_id:
                return "stale"
            await buf.expire_if_stalled()
            if buf.done:
                return "finished"
            cancelled = await buf.fail("后台任务已由控制台停止。", 499, "cancelled")
            return "cancelled" if cancelled else "finished"

    def register_pump(self, stream_id: str, task: asyncio.Task,
                      expected: Optional[ResumableBuffer] = None) -> None:
        buf = self._buffers.get(stream_id)
        if buf is None or (expected is not None and buf is not expected):
            task.cancel()
            return
        buf._pump_task = task
        self._pumps[stream_id] = task

        def on_done(completed):
            # 旧任务稍后退出时，不能移除同指纹新任务的登记。
            if self._pumps.get(stream_id) is completed:
                self._pumps.pop(stream_id, None)
            if not completed.cancelled():
                completed.exception()
            if not buf.done:
                asyncio.create_task(buf.fail("后台任务意外结束，请重试。", 503, "upstream_error"))

        task.add_done_callback(on_done)

    def cancel_all_pumps(self) -> None:
        """取消所有后台泵任务（服务停机时调用）。"""
        for task in list(self._pumps.values()):
            if not task.done():
                task.cancel()
        self._pumps.clear()

    async def _evict_locked(self) -> None:
        """字节软上限只回收无读者的已完成缓冲，优先回收已经交付的。"""
        limit = max_streams()
        total_bytes = sum(buf.byte_size for buf in self._buffers.values())
        if len(self._buffers) <= limit and total_bytes <= MAX_BUFFER_BYTES:
            return
        finished = sorted((b for b in self._buffers.values() if b.done and b.readers == 0),
                          key=lambda x: (not x.fully_delivered, x.finished_at or x.created_at))
        for buf in finished:
            if len(self._buffers) <= limit and total_bytes <= MAX_BUFFER_BYTES:
                return
            await self._drop_locked(buf.id)
            total_bytes -= buf.byte_size
        while len(self._buffers) > limit:
            oldest = min(self._buffers.values(), key=lambda x: x.created_at)
            await self._drop_locked(oldest.id)

    async def sweep(self) -> int:
        """清掉超过 TTL 的已完成缓冲（有读者在读的不动）。"""
        ttl = ttl_seconds()
        now = time.time()
        removed = 0
        async with self._lock:
            for sid, buf in list(self._buffers.items()):
                # 生成截止时间优先于读者数量，避免活动连接让悬挂任务一直存活。
                await buf.expire_if_stalled()
                buf.log_wait_if_due()
                if buf.readers > 0:
                    continue
                ref = buf.finished_at or buf.last_access
                if buf.status == "error" and not buf.saw_midstream_error:
                    retention = 5.0
                elif buf.delivered_at is not None:
                    ref = buf.delivered_at
                    retention = min(ttl, 60.0)
                else:
                    retention = ttl
                if buf.done and (now - ref) > retention:
                    await self._drop_locked(sid)
                    removed += 1
            await self._evict_locked()
        if removed:
            print(f"🧹 [续传缓冲] 已清理 {removed} 个过期响应缓冲。")
        return removed

    async def sweeper_loop(self, interval: float = 60.0) -> None:
        while True:
            try:
                await asyncio.sleep(interval)
                await self.sweep()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"⚠️ [续传缓冲] 清理任务异常（已忽略）：{type(e).__name__}")


resumable_store = ResumableStore()


class DetachedRequest:
    """前端断连不传递给上游；任务结束后才停止后续调用或重试。"""

    MANUAL_STOP_PHASE = "已手动停止"

    def __init__(self, request: Any, buf: Optional[ResumableBuffer] = None):
        self._request = request
        self._buf = buf

    async def is_disconnected(self) -> bool:
        return self._buf is not None and self._buf.done

    async def cancel_from_console(self) -> str:
        if self._buf is None:
            return "missing"
        return await resumable_store.cancel(self._buf.id, self._buf.attempt_id)

    def was_stopped_from_console(self) -> bool:
        return self._buf is not None and self._buf.phase == self.MANUAL_STOP_PHASE

    def __getattr__(self, item):
        return getattr(self._request, item)


def _as_text(chunk: Any) -> str:
    if isinstance(chunk, bytes):
        return chunk.decode("utf-8", errors="replace")
    return str(chunk)


def frame_with_id(seq: int, frame: str) -> str:
    """给 SSE 数据帧加上事件 ID，供 Last-Event-ID 续传。

    注释帧（以 `:` 开头）不带 id —— 它不是事件，带 id 会污染客户端游标。
    """
    if frame.startswith("data:"):
        return f"id: {seq}\n{frame}"
    return frame


async def pump_stream(buf: ResumableBuffer, body_iterator: AsyncIterator[Any]) -> None:
    """后台把上游 SSE 帧抽进缓冲区，不因前端断连取消。

    每个 data 帧按落缓冲的顺序分配单调序列号并写入 `id:` 行，
    前端凭 Last-Event-ID / resume_from 续传时与这里的序号对齐。
    """
    saw_error = False
    try:
        iterator = aiter(body_iterator)
        while not buf.done:
            try:
                chunk = await buf.await_upstream(anext(iterator))
            except StopAsyncIteration:
                break
            text = _as_text(chunk)
            if is_keepalive_frame(text):
                continue
            saw_error = saw_error or is_error_frame(text)
            await buf.append(frame_with_id(buf.next_seq, text), is_model_output=is_real_output_frame(text))
            if buf.next_seq == 1:
                buf.phase = "读取上游事件"
                buf.log_lifecycle("首个上游事件", "数据帧可能包含思考、工具调用或错误，尚不能判定正文已显示")
        if buf.done:
            return
        if not buf.events or not buf.events[-1].strip().endswith("[DONE]"):
            await buf.append(frame_with_id(buf.next_seq, DONE_FRAME))
        buf.saw_midstream_error = saw_error and buf.has_model_output
        await buf.finish("error" if saw_error else "done",
                         error="上游返回错误响应。" if saw_error else None,
                         status_code=502 if saw_error else 200)
    except asyncio.CancelledError:
        await buf.fail("上游读取任务被取消，请重试。", 499, "upstream_error")
        raise
    except ResumableTimeoutError:
        pass  # 截止时间处理已经写入错误及终止帧。
    except Exception as e:
        buf.log_lifecycle("上游读取异常", f"异常类型={type(e).__name__}")
        buf.saw_midstream_error = buf.has_model_output
        await buf.fail(str(e)[:1024], 500, "upstream_error")
    finally:
        aclose = getattr(body_iterator, "aclose", None)
        if aclose:
            try:
                await aclose()
            except Exception:
                pass


async def sse_from_buffer(buf: ResumableBuffer, start_seq: int = 0,
                          fastapi_request: Optional[Any] = None) -> AsyncIterator[str]:
    """把缓冲区内容按 SSE 吐给当前这条前端连接（可从任意 seq 续取）。

    事件落缓冲时已带 `id: <seq>`（见 pump_stream），这里原样吐出，不再二次加工。
    """
    if start_seq > 0:
        buf.log_lifecycle("续传起点", f"从事件 #{start_seq} 开始")
    delivered_done = False
    completed = False
    sent_events = 0
    i = max(0, start_seq)
    buf.enter_reader()
    try:
        # 立即建立下游响应，等待期间也定期保活；不污染续传游标。
        yield ": keep-alive\n\n"
        while True:
            fake_on = bool(_setting("fake_streaming"))
            try:
                interval = max(0.5, float(_setting("fake_streaming_interval") or 1.0))
            except (TypeError, ValueError):
                interval = 1.0
            await buf.wait_for(i, interval if fake_on else HEARTBEAT_INTERVAL_SECONDS)
            if i < buf.next_seq:
                frame = buf.events[i]
                i += 1
                sent_events += 1
                buf.last_access = time.time()
                yield frame
                if frame.strip().endswith("[DONE]"):
                    delivered_done = True
            elif buf.done:
                completed = True
                break
            else:
                if fastapi_request is not None:
                    try:
                        if await fastapi_request.is_disconnected():
                            break
                    except Exception:
                        pass
                yield make_keepalive_sse(buf.model) if fake_on else ": keep-alive\n\n"
    finally:
        buf.leave_reader()
        if not completed:
            action = "后台仍会接收，可续传或在控制台停止此任务" if not buf.done else "缓冲已结束"
            buf.log_lifecycle("下游读取中断", f"本连接已输出={sent_events}个事件；{action}")
    if delivered_done and buf.status != "error":
        buf.mark_delivered()
    buf.log_lifecycle("下游发送结束", f"本连接已输出={sent_events}个事件；终止帧={'已输出' if delivered_done else '未输出'}；不代表客户端已显示")
