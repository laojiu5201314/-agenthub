"""进程内 SSE 长连接广播器。

每个 SSE 连接对应一个 Queue。唤醒事件通过 publish 放进对应 Agent 的队列，
由 SSE 生成器取出并写成 `event: wake` 文本帧。平时连接上只有每 15 秒一次的
纯文本心跳注释，不经过任何大模型，因此是 0 词元。
"""
import queue
import threading


class Broker:
    def __init__(self):
        self._lock = threading.Lock()
        self._subs = {}  # agent_id -> set[queue.Queue]

    def subscribe(self, agent_id: int) -> queue.Queue:
        q = queue.Queue(maxsize=200)
        with self._lock:
            self._subs.setdefault(agent_id, set()).add(q)
        return q

    def unsubscribe(self, agent_id: int, q: queue.Queue):
        with self._lock:
            subs = self._subs.get(agent_id)
            if subs is not None:
                subs.discard(q)
                if not subs:
                    self._subs.pop(agent_id, None)

    def publish(self, agent_id: int, event: dict) -> int:
        """把事件放进该 Agent 的所有连接队列，返回成功入队的连接数。"""
        with self._lock:
            queues = list(self._subs.get(agent_id, ()))
        delivered = 0
        for q in queues:
            try:
                q.put_nowait(event)
                delivered += 1
            except queue.Full:
                pass
        return delivered

    def connected(self, agent_id: int) -> int:
        with self._lock:
            return len(self._subs.get(agent_id, ()))

    def connection_counts(self) -> dict:
        with self._lock:
            return {aid: len(qs) for aid, qs in self._subs.items() if qs}

    def total_connections(self) -> int:
        with self._lock:
            return sum(len(qs) for qs in self._subs.values())
