"""HOLD 증거 재조회 요청 받기 (docs/classifier.md 9절, GPU-365).

운영자가 Admin 화면에서 HOLD 사건의 「증거 재조회」를 누르면 Backend가 요청 토픽에 봉투 1건을 낸다.
분류기 몫은 action=recheck_fault뿐이다(배치 · init 재확인은 다른 서비스가 받는다).
여기서는 「이 요청을 조사할 것인가」를 정하고(Inbox), 조사 결과를 결과 토픽에 낸다(Results). Handler가 둘을 잇는다.
새 장애 사건은 여기서 내지 않는다. 조사(investigate)를 맡은 쪽이 기존 gpu.fault 경로로 낸다.
"""
from __future__ import annotations

import json
import re
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from .event import Context, iso_z
from .intended import Lifecycle
from .pipeline import log, logger
from .publish import ENVELOPE_SCHEMA_VERSION, SOURCE, Producer
from .signals import Signal

REQUEST_TYPE = "recovery.evidence_recheck_requested"
ACTION = "recheck_fault"

ACCEPTED = "accepted"           # 조사한다
NOT_OURS = "not_ours"           # 다른 type · 다른 action. 다른 서비스 몫
INVALID = "invalid"             # 필요한 값이 없거나 모양이 틀림
EXPIRED = "expired"             # expires_at이 지남. Backend가 이미 만료로 본다
DUPLICATE = "duplicate"         # 같은 (source_event_id, request_id)를 이미 받음
INACTIVE = "execution_inactive"     # 그 세대는 끝났다(세대가 올랐거나 사용자 중단 · 펜싱). 결과 토픽의 result_code와 같은 이름

# 결과 토픽의 result_code (한송이 2026-12-07). INACTIVE까지 넷
RESULT_TYPE = "recovery.evidence_recheck_result"
PUBLISHED = "published"         # 장애가 확인돼 새 gpu.fault를 냈다. new_event_id가 붙는다
NO_EVIDENCE = "no_evidence"     # 조회는 됐는데 그 실행에서 장애 근거를 못 찾았다
LOOKUP_FAILED = "lookup_failed"     # Mimir · Loki 조회가 실패해 판단하지 못했다
RESULT_CODES = (PUBLISHED, NO_EVIDENCE, LOOKUP_FAILED, INACTIVE)


class LookupFailed(Exception):
    """Mimir · Loki 조회가 실패해 장애가 있었는지 없었는지 말할 수 없다."""


# (요청, 지금) → 새로 낸 gpu.fault의 event_id. 근거를 못 찾았으면 None, 조회가 실패했으면 LookupFailed
Investigate = Callable[["Request", datetime], "str | None"]

# 요청이 유효한 시간. Backend가 요청마다 expires_at에 넣는 값과 같다(recheckTTL). 시작할 때 되읽는 범위로 쓴다
TTL = timedelta(minutes=15)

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

    def restore(self, envelope: dict[str, Any]) -> None:
        """시작할 때 Kafka gpu.fault에서 읽은 사건 1건. 재조회로 낸 사건이면 그 요청을 이미 받은 것으로 기억한다.
        요청 토픽도 최근 TTL만큼 되읽으므로, 이것이 없으면 재시작 뒤 같은 요청으로 같은 사건을 또 낸다.
        사건을 내지 않고 끝난 요청(근거 없음 등)은 되살리지 않는다: 다시 조사해도 사건은 나가지 않는다."""
        e = envelope.get("payload")
        if envelope.get("source") != SOURCE or not isinstance(e, dict):
            return
        key = (e.get("source_event_id"), e.get("recheck_request_id"))
        if not all(isinstance(k, str) for k in key):
            return
        try:
            at = datetime.fromisoformat(str(envelope.get("occurred_at")).replace("Z", "+00:00"))
        except ValueError:
            return
        with self._lock:
            self._seen[key] = at + TTL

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


def result(r: Request, code: str, now: datetime, new_event_id: str | None = None) -> dict[str, Any]:
    """요청과 같은 봉투 형식. 같은 요청의 결과는 event_id가 같아 받는 쪽이 한 번만 반영할 수 있다.

    두 ID 사이는 ID에 올 수 없는 글자(/)로 나눈다. -로 이으면 ("a-b", "c")와 ("a", "b-c")가 같은 event_id가 된다.
    """
    if code not in RESULT_CODES or (code == PUBLISHED) != (new_event_id is not None):
        raise ValueError(f"result_code {code}: new_event_id는 published일 때만, 그리고 반드시 붙는다")
    payload = {"request_id": r.request_id, "source_event_id": r.source_event_id, "action": ACTION, "result_code": code}
    if new_event_id is not None:
        payload["new_event_id"] = new_event_id
    return {
        "event_id": f"hold-recheck-result/{r.source_event_id}/{r.request_id}",
        "schema_version": ENVELOPE_SCHEMA_VERSION,
        "type": RESULT_TYPE,
        "occurred_at": iso_z(now),
        "source": SOURCE,
        "cluster": r.cluster,
        "job_id": r.job_id,
        "generation": r.generation,
        "payload": payload,
    }


class Results:
    def __init__(self, producer: Producer, topic: str):
        self.producer = producer
        self.topic = topic

    def publish(self, r: Request, code: str, now: datetime, new_event_id: str | None = None) -> dict[str, Any]:
        """브로커가 받았다고 답할 때까지 기다린다. 파티션 키는 요청과 같은 job_id."""
        env = result(r, code, now, new_event_id)
        failed: list[Any] = []
        self.producer.produce(
            self.topic, key=r.job_id.encode(), value=json.dumps(env, ensure_ascii=False).encode(), headers=[],
            on_delivery=lambda err, _msg: failed.append(err) if err is not None else None)
        if self.producer.flush(10.0) or failed:
            raise RuntimeError(f"Kafka 전달 실패: {failed[0] if failed else '10초 안에 확인 못 함'}")
        return env


def investigator(find: Callable[[str, str, int], "tuple[Signal, Context] | None"],
                 republish: Callable[[Signal, Context, datetime, "tuple[str, str]"],
                                     "tuple[str, str | None]"]) -> Investigate:
    """조사 = 그 실행의 실패를 다시 찾고(enrich.py failed_execution), 찾았으면 새 사건으로 낸다(pipeline.py republish).
    요청에 적힌 노드는 넘기지 않는다: 그 값이 틀려서 온 요청일 수 있다. 작업 · 세대 · 클러스터로만 찾는다."""
    def investigate(r: Request, now: datetime) -> str | None:
        try:
            found = find(r.cluster, r.job_id, r.generation)
        except Exception as e:
            raise LookupFailed(f"조회 실패: {e!r}") from e
        if found is None:
            return None
        outcome, event_id = republish(*found, now, (r.request_id, r.source_event_id))
        if event_id is None:    # 그때 수집 경로가 죽어 있어 확인하지 못했거나(hold), 사건을 내지 못했다
            raise LookupFailed(f"새 사건을 내지 못함: {outcome}")
        return event_id

    return investigate


class Handler:
    """요청 토픽의 봉투 1건 → 걸러서 → 조사 → 결과 토픽. 토픽을 읽는 스레드가 부른다."""

    def __init__(self, inbox: Inbox, results: Results, investigate: Investigate,
                 count: Callable[[str], None] = lambda outcome: None):
        self.inbox = inbox
        self.results = results
        self.investigate = investigate
        self.count = count      # 처리 결과별 횟수를 올린다(지표)

    def handle(self, envelope: dict[str, Any], now: datetime) -> str:
        """예외를 밖으로 내지 않는다. 읽는 스레드는 handle이 실패하면 재시작 전까지 「못 읽음」으로 남는다."""
        outcome, r = self.inbox.accept(envelope, now)
        new_event_id = None
        if outcome == ACCEPTED:
            try:
                new_event_id = self.investigate(r, now) or None
                outcome = PUBLISHED if new_event_id else NO_EVIDENCE
            except LookupFailed as e:
                outcome = LOOKUP_FAILED
                log("recheck.lookup_failed", request_id=r.request_id, reason=str(e))
            except Exception:       # 조사 코드의 버그. 요청한 사람에게는 「판단 못 함」으로 돌려준다
                outcome = LOOKUP_FAILED
                logger.exception("recheck failed")
        if r is not None:
            log("recheck", outcome=outcome, request_id=r.request_id, source_event_id=r.source_event_id,
                cluster=r.cluster, job_id=r.job_id, generation=r.generation, reason_code=r.reason_code,
                new_event_id=new_event_id)
        self.count(outcome)
        if outcome in RESULT_CODES:
            try:
                self.results.publish(r, outcome, now, new_event_id)
            except Exception as e:      # 새 사건은 이미 나갔을 수 있다. 결과만 못 알린 것이고 Admin에는 요청이 만료로 보인다
                log("recheck.result_failed", request_id=r.request_id, outcome=outcome, reason=repr(e))
                self.count("result_failed")
        return outcome
