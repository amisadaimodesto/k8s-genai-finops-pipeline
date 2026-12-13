from collections import deque
from datetime import datetime, timezone
import json
from pathlib import Path
import queue
import threading
import time

LOCAL_BASE = Path("/tmp/finops-lakehouse")
LOCAL_SILVER = LOCAL_BASE / "silver"
LOCAL_SILVER.mkdir(parents=True, exist_ok=True)


class InMemoryBroker:
    """Emula Redis Streams, Consumer Group, DLQ e Live Logs quando fora de um cluster K8s."""

    def __init__(self):
        self.stream_queue: queue.Queue[tuple[str, dict]] = queue.Queue()
        self.stream_total = 0
        self.dlq: deque[dict] = deque(maxlen=200)
        self.live_logs: deque[dict] = deque(maxlen=90)
        self.consumers: dict[str, dict] = {}
        self._lock = threading.Lock()
        self._seq = 0
        self._rate_counts: dict[int, int] = {}

    def push_log(self, actor: str, level: str, msg: str):
        ts = datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]
        self.live_logs.appendleft({"ts": ts, "actor": actor, "level": level, "msg": msg})

    def publish(self, payload: dict) -> str:
        with self._lock:
            self._seq += 1
            msg_id = f"{int(time.time()*1000)}-{self._seq}"
            self.stream_total += 1
        self.stream_queue.put((msg_id, payload))
        return msg_id

    def acquire_rate_token(self, limit_per_sec: int):
        while True:
            sec = int(time.time())
            with self._lock:
                cnt = self._rate_counts.get(sec, 0) + 1
                self._rate_counts[sec] = cnt
                if len(self._rate_counts) > 5:
                    for old in [k for k in self._rate_counts if k < sec - 2]:
                        self._rate_counts.pop(old, None)
            if cnt <= limit_per_sec:
                return
            time.sleep(0.1)


BROKER = InMemoryBroker()
