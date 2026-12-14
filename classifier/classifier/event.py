"""신호 + 판정 → v1 장애 이벤트 (docs/fault-event.md 2절). 모든 필드를 채우고 없는 값은 null."""
from __future__ import annotations

import secrets
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .rules import SITE_SIGNALS, Verdict
from .signals import Signal

DCGM_XID_METRIC = "DCGM_FI_DEV_XID_ERRORS"
STRAGGLER_METRIC = "train_rank_compute_seconds_ratio"      # 그 랭크 계산 시간 ÷ 랭크 중앙값 (알람 annotation ratio)
STALL_METRIC = "train_current_step"     # 멈춤 사건의 근거 지표. 값은 싣지 않는다(알람이 주지 않는다)
STALL_CODE = "stall"                    # 멈춤 사건의 dedup_key 코드
SITE_RECOVERED_CODE = "site_recovered"  # 사이트 정상화 사건의 dedup_key 코드


@dataclass(frozen=True)
class Context:
    """신호에 없어 Mimir(작업 실패의 node, log_line · oom은 Loki)에서 채우는 값 (enrich.py)."""
    az: str
    collector_healthy: bool
    job_id: str | None = None
    generation: int | None = None
    gpu_uuid: str | None = None     # 커널 로그 경로는 PCI 주소만 알아서 dcgm-exporter 라벨로 찾은 값
    # site · node_lost 전용: 끊기기 직전까지 그 클러스터(node_lost는 그 노드)에서 Running이던 (작업, 세대). 조회가 실패하면 None
    jobs: tuple[tuple[str, int | None], ...] | None = None
    # job_failed 전용: trainer 로그에서 찾은, 가장 먼저 죽은 Pod의 노드와 그 로그 줄. 못 찾으면 None
    node: str | None = None
    log_line: str | None = None     # Pod 종료 · 작업 실패에서 메모리 부족 줄 · 학습 코드의 예외 줄을 찾았으면 그 줄
    oom: bool = False               # trainer 로그(GPU) · 커널 로그(컨테이너 한도)에서 메모리 부족을 확인했다 → refuse (rules.py)
    # 커널 로그에서 그 Pod가 노드 전체 메모리 부족으로 죽은 줄을 찾았다. 한도를 넘은 것이 아니다 → 거절하지 않는다 (rules.py, GPU-222)
    node_oom: bool = False
    code_error: bool = False        # trainer 로그의 예외 줄로 학습 코드 문제를 확인했다 → refuse (enrich.py _code_error, GPU-356)
    # job_failed 전용: 그 작업의 Pod가 쫓겨났다(Evicted). "pod" = 그 Pod의 한도 초과, "node" = 그 노드가 디스크 · 메모리 압박(또는 모름)
    evicted: str | None = None
    # job_failed 전용: 그 작업의 노드가 재조정 권고를 받았고 노드그룹이 비우는 중(cordon)이었다. 그 노드는 node에 싣는다
    rebalanced: bool = False
    # straggler 전용: 그 작업 · 세대의 평균 step 시간 (지금, 느려지기 직전). 하나라도 못 구하면 None
    step_seconds: tuple[float, float] | None = None
    evidence: dict[str, Any] | None = None      # straggler 전용: 사건에 넣을 straggler_evidence (pipeline.py가 채운다)
    worth: bool = True              # straggler 전용: 옮길 만하다. False면 hold (rules.py)
    # site 전용(SITE_EVIDENCE를 켰을 때만): AWS API로 본 터널 · 인스턴스 값(enrich.py). 꺼져 있으면 None
    site: dict[str, Any] | None = None
    site_evidence: dict[str, Any] | None = None     # site 전용: 사건에 넣을 site_evidence (pipeline.py가 채운다)


def iso_z(ts: datetime) -> str:
    return ts.isoformat().replace("+00:00", "Z")


def dedup_target(s: Signal, ctx: Context) -> str:
    """대상 = gpu_uuid, 없으면 node, site는 cluster/작업(작업을 못 찾으면 cluster).
    Pod 종료는 그 Pod(같은 노드의 다른 Pod가 끝난 것은 다른 사건), 작업 실패는 cluster/작업/세대."""
    if s.signal in SITE_SIGNALS and ctx.job_id:
        return f"{s.cluster}/{ctx.job_id}"     # 사이트 1건이 작업마다 사건이 된다. 키가 같으면 두 번째 작업부터 중복으로 버려진다
    if s.signal in ("job_failed", "stall"):
        return f"{s.cluster}/{s.job_id}/g{s.generation}"   # 작업 · 세대마다 1건
    return s.pod or s.gpu_uuid or ctx.gpu_uuid or s.node or s.cluster


def dedup_code(s: Signal) -> str:
    """코드 = xid, 없으면 source. 멈춤은 source가 pod라 작업 실패와 대상 · 코드가 같아진다 → 따로 stall.
    사이트 정상화도 source가 site라 끊김과 같아진다 → 따로 site_recovered. 같으면 ±45초 창 안의 다음 끊김(hold)이
    정상화의 중복으로 걸러진다(12/11 터널 재끊김에서 사건이 안 나감)."""
    if s.signal == "stall":
        return STALL_CODE
    if s.signal == "site_recovered":
        return SITE_RECOVERED_CODE
    return str(s.xid) if s.xid is not None else s.source


def build(s: Signal, v: Verdict, ctx: Context, dedup_key: str,
          correlated: list[dict[str, str]] | None = None, recheck: tuple[str, str] | None = None) -> dict[str, Any]:
    """recheck = HOLD 증거 재조회로 내는 사건일 때 (요청 ID, 원본 사건 ID). 추적용 선택 필드 두 개로 실린다."""
    event_id = secrets.token_hex(16)        # trace-id와 같은 값. 판정마다 새로 만든다(재판정 포함)
    from_dcgm = s.source == "dcgm"
    metric, value = (STRAGGLER_METRIC, s.ratio) if s.signal == "straggler" else \
        (DCGM_XID_METRIC, s.xid) if from_dcgm else (STALL_METRIC, None) if s.signal == "stall" else (None, None)
    return {
        "schema_version": "1",
        "event_id": event_id,
        "traceparent": f"00-{event_id}-{secrets.token_hex(8)}-01",
        "ts": iso_z(s.ts),
        "cluster": s.cluster,
        "az": ctx.az,
        "node": s.node or ctx.node,
        "gpu_uuid": None if s.signal in SITE_SIGNALS else (s.gpu_uuid or ctx.gpu_uuid),
        "job_id": ctx.job_id,
        "generation": ctx.generation,
        "source": s.source,
        "raw": {
            "xid": s.xid,
            "exit_code": s.exit_code,
            "metric": metric,
            "value": value,
            "log_line": ctx.log_line or s.log_line,
        },
        "correlated": correlated or [],
        "collector_healthy": ctx.collector_healthy,
        "dedup_key": dedup_key,
        "category": v.category,
        "confidence": v.confidence,
        "suggested_action": v.action,
        **({"straggler_evidence": ctx.evidence} if ctx.evidence else {}),
        **({"site_evidence": ctx.site_evidence} if ctx.site_evidence else {}),
        **({"recheck_request_id": recheck[0], "source_event_id": recheck[1]} if recheck else {}),
    }
