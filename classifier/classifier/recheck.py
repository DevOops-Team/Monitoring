"""HOLD 증거 재조회 요청 받기 (docs/classifier.md 9절, GPU-365).

운영자가 Admin 화면에서 HOLD 사건의 「증거 재조회」를 누르면 Backend가 요청 토픽에 봉투 1건을 낸다.
분류기 몫은 action=recheck_fault뿐이다(배치 · init 재확인은 다른 서비스가 받는다).
여기서는 「이 요청을 조사할 것인가」만 정한다. 조사와 발행은 받는 쪽이 한다.
"""
from __future__ import annotations

import re
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .intended import Lifecycle

REQUEST_TYPE = "recovery.evidence_recheck_requested"
ACTION = "recheck_fault"

ACCEPTED = "accepted"           # 조사한다
NOT_OURS = "not_ours"           # 다른 type · 다른 action. 다른 서비스 몫
INVALID = "invalid"             # 필요한 값이 없거나 모양이 틀림
EXPIRED = "expired"             # expires_at이 지남. Backend가 이미 만료로 본다
DUPLICATE = "duplicate"         # 같은 (source_event_id, request_id)를 이미 받음
INACTIVE = "execution_inactive"     # 그 세대는 끝났다(세대가 올랐거나 사용자 중단 · 펜싱). 결과 토픽의 result_code와 같은 이름

# 조회식(PromQL · LogQL)에 들어가는 값이라 모양을 좁게 받는다
_NAME = re.compile(r"^[A-Za-z0-9]([-A-Za-z0-9_.]{0,251}[A-Za-z0-9])?$")
_ID = re.compile(r"^[A-Za-z0-9][-A-Za-z0-9_.:]{0,199}$")


@dataclass(frozen=True)
class Request:
    request_id: str
    source_event_id: str        # HOLD된 원본 사건. gpu.fault가 아니라 job.failed의 ID일 수도 있다 → 추적용, 조회 키로 쓰지 않는다
    cluster: str
    job_id: str
    generation: int             # 확인할 원래 세대(장애가 난 세대)
    expires_at: datetime
    reason_code: str | None = None      # old_placement_mismatch | unclassified_job_failure
    node: str | None = None             # 원본 사건에 있었을 때만 온다


def parse(envelope: dict[str, Any]) -> Request | None:
    """분류기 몫이 아니면 None. 분류기 몫인데 모양이 틀리면 ValueError."""
    payload = envelope.get("payload")
    if envelope.get("type") != REQUEST_TYPE or not isinstance(payload, dict) or payload.get("action") != ACTION:
        return None
    generation, expires = envelope.get("generation"), payload.get("expires_at")
    if type(generation) is not int or generation < 0:
        raise ValueError("generation: 정수가 아님")
    if type(expires) not in (int, float):
        raise ValueError("expires_at: 숫자가 아님")
    node = payload.get("node")
    return Request(
        request_id=_match(_ID, payload, "request_id"), source_event_id=_match(_ID, payload, "source_event_id"),
        cluster=_match(_NAME, envelope, "cluster"), job_id=_match(_NAME, envelope, "job_id"), generation=generation,
        expires_at=datetime.fromtimestamp(expires, timezone.utc),
        reason_code=payload.get("reason_code") if isinstance(payload.get("reason_code"), str) else None,
        node=None if node is None else _match(_NAME, payload, "node"))


def _match(pattern: re.Pattern[str], source: dict[str, Any], name: str) -> str:
    v = source.get(name)
    if not isinstance(v, str) or not pattern.fullmatch(v):
        raise ValueError(f"{name}: 없거나 형식이 틀림")
    return v


class Inbox:
    """받은 요청을 기억해 같은 요청을 한 번만 통과시킨다. 기억은 그 요청이 만료될 때까지만 둔다(그 뒤로는 만료로 걸린다)."""

    def __init__(self, lifecycle: Lifecycle) -> None:
        self.lifecycle = lifecycle
        self._lock = threading.Lock()
        self._seen: dict[tuple[str, str], datetime] = {}    # (source_event_id, request_id) → expires_at

    def accept(self, envelope: dict[str, Any], now: datetime) -> tuple[str, Request | None]:
        try:
            r = parse(envelope)
        except ValueError:
            return INVALID, None
        if r is None:
            return NOT_OURS, None
        if r.expires_at <= now:
            return EXPIRED, r
        with self._lock:
            self._seen = {k: exp for k, exp in self._seen.items() if exp > now}
            key = (r.source_event_id, r.request_id)
            if key in self._seen:
                return DUPLICATE, r
            self._seen[key] = r.expires_at
        # job.lifecycle을 못 읽고 있으면 여기서 못 거른다. 그래도 조사는 한다: 새 사건이 나가도 복구 여부는 컨트롤러가 다시 확인한다
        latest = self.lifecycle.latest(r.job_id)
        if self.lifecycle.intended(r.job_id, r.generation) or (latest is not None and latest > r.generation):
            return INACTIVE, r
        return ACCEPTED, r
