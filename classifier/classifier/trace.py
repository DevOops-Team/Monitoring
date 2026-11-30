"""발행한 사건 1건 = trace 1개 (GPU-325). 감지 · 분류에 걸린 시간을 Tempo에 남긴다.

span 3개:
  gpu.fault  원본 신호 시각 → 발행 완료. span-id = 사건 traceparent의 parent-id → 받는 쪽(복구 컨트롤러)이 이걸 부모로 잇는다
  detect     원본 신호 시각 → 분류기가 알람을 처음 받은 시각 (수집 + 룰 평가 + Alertmanager)
  classify   처음 받은 시각 → 발행 완료 (대기 + 조회 + 판정 + Kafka)

OpenTelemetry SDK를 쓰지 않는다: trace-id · 뿌리 span-id가 이미 정해진 값(event_id · traceparent)이고 시작 시각이 과거라
SDK로는 ID 생성기를 바꿔 끼워야 한다. 사건당 span 3개라 OTLP/HTTP JSON을 직접 보낸다(Mimir · Loki 조회와 같은 urllib).
트레이스는 판정 · 발행을 막지 않는다: 발행이 끝난 뒤 큐에 넣고 별도 스레드가 보낸다. 실패하면 버린다.
"""
from __future__ import annotations

import json
import queue
import secrets
import threading
import urllib.request
from datetime import datetime
from typing import Any, Callable

SERVICE = "classifier"
ROOT_ATTRS = ("cluster", "node", "job_id", "generation", "source", "category", "suggested_action", "dedup_key")


def _nano(ts: datetime) -> str:
    return str(int(ts.timestamp() * 1_000_000_000))


def _attrs(values: dict[str, Any]) -> list[dict[str, Any]]:
    """None은 뺀다. OTLP JSON은 정수를 문자열로 받는다."""
    out = []
    for k, v in values.items():
        if v is None:
            continue
        value = {"boolValue": v} if isinstance(v, bool) else {"intValue": str(v)} if isinstance(v, int) \
            else {"stringValue": str(v)}
        out.append({"key": k, "value": value})
    return out


def build(event: dict[str, Any], *, alert: str, type_: str, received_at: datetime, published_at: datetime,
          waited: bool = False) -> dict[str, Any]:
    """사건 → OTLP/HTTP JSON 본문. received_at = 이 사건이 된 알람을 분류기가 처음 받은 시각."""
    trace_id = event["event_id"]
    root_id = event["traceparent"].split("-")[2]
    start = datetime.fromisoformat(event["ts"].replace("Z", "+00:00"))
    received = max(received_at, start)      # 시계 차이로 신호 시각이 더 늦게 찍혀도 길이가 음수가 되지 않게
    end = max(published_at, received)

    def span(name: str, span_id: str, parent: str | None, begin: datetime, finish: datetime,
             attrs: dict[str, Any]) -> dict[str, Any]:
        return {"traceId": trace_id, "spanId": span_id, **({"parentSpanId": parent} if parent else {}),
                "name": name, "kind": 1, "startTimeUnixNano": _nano(begin), "endTimeUnixNano": _nano(finish),
                "attributes": _attrs(attrs)}

    spans = [
        span("gpu.fault", root_id, None, start, end,
             {**{k: event.get(k) for k in ROOT_ATTRS}, "alert": alert, "type": type_}),
        span("detect", secrets.token_hex(8), root_id, start, received, {"alert": alert}),
        span("classify", secrets.token_hex(8), root_id, received, end,
             {"correlated": len(event.get("correlated") or []), "waited": waited}),
    ]
    return {"resourceSpans": [{
        "resource": {"attributes": _attrs({"service.name": SERVICE})},
        "scopeSpans": [{"scope": {"name": SERVICE}, "spans": spans}],
    }]}


def http_send(endpoint: str, timeout: float = 3.0) -> Callable[[dict[str, Any]], None]:
    url = endpoint.rstrip("/") + "/v1/traces"

    def send(body: dict[str, Any]) -> None:
        req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout):
            pass

    return send


class Exporter:
    """큐 + 전송 스레드. submit은 기다리지 않는다. 큐가 찼거나 전송이 실패하면 on_fail(이유)만 부르고 버린다."""

    def __init__(self, send: Callable[[dict[str, Any]], None], on_fail: Callable[[str], None] = lambda _reason: None,
                 maxsize: int = 100):
        self.send, self.on_fail = send, on_fail
        self.queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize)
        threading.Thread(target=self._run, name="trace-export", daemon=True).start()

    def submit(self, body: dict[str, Any]) -> None:
        try:
            self.queue.put_nowait(body)
        except queue.Full:
            self.on_fail("queue_full")

    def _run(self) -> None:
        while True:
            body = self.queue.get()
            try:
                self.send(body)
            except Exception as e:      # 어떤 실패도 스레드를 죽이지 않는다
                self.on_fail(repr(e))
            finally:
                self.queue.task_done()
