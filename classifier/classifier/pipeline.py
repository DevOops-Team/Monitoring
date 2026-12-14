"""알람 1건을 끝까지 처리한다: 정규화 → 보강 → 판정 → 중복 제거 → 조립 → 발행 (docs/classifier.md 1절).

Pod 종료 · 작업 실패 신호만 길이 다르다. 의도된 종료인지 확인하려고 신호 시각 + 30초까지 기다렸다가 판정한다 (4절).
작업 실패(job_failed)는 죽은 Pod가 지워져 Pod 종료 알람이 못 본 경우를 잡는다. 같은 작업 · 세대에 둘 다 오면 먼저 낸 쪽만 사건이다.
사이트 신호는 그 클러스터에서 돌던 작업마다 사건 1건을 낸다(컨트롤러가 사건 1건 = 작업 1개로 대피한다).
GPU 노드 소실은 그 노드에서 돌던 작업 1개의 사건을 낸다(작업이 없으면 사건 없음).
스트래글러는 느린 동안 알람이 계속 온다. 작업 · 세대 · 노드마다 사건 1건만 내고, 옮길 만한지(straggler_evidence)를 같이 싣는다.
"""
from __future__ import annotations

import json
import logging
import threading
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any, Callable

from prometheus_client import CollectorRegistry, Counter, Gauge

from . import dedup, intended
from .event import STALL_CODE, Context, build, dedup_code, dedup_target, iso_z
from .intended import Lifecycle
from .publish import SOURCE, InvalidEvent, Publisher, validate
from .model import ASKING, Answer, Asked, Recorder
from .rules import EXIT_SIGNALS, Rules, Verdict
from .signals import RejectError, Signal, parse_alert

logger = logging.getLogger("classifier")

POD_EXIT_WAIT = timedelta(seconds=30)       # 임시값. E2E에서 job.fenced와 Pod 종료의 실제 간격을 재서 고친다
# 종료 신호를 판정할 때 그 작업의 노드가 죽는 중이면 신호 시각부터 이만큼까지 노드 소실 사건을 기다린다.
# 노드 사건은 마지막 Ready 샘플 뒤 약 55초에 나간다(수집 15 + for 15 + 평가 지연 15 + 여유). 그 두 배
NODE_WAIT = timedelta(seconds=120)
# 종료 신호를 낼 때 모델이 아직 답하는 중이면 그 알람을 받은 때부터 이만큼까지만 기다린다. 넘으면 판정 표대로 낸다.
# 모델 요청은 1 ~ 20초 걸렸다(12/08). 답이 먼저 오면 기다리지 않는다
MODEL_WAIT = timedelta(seconds=20)
MAX_PENDING = 1000                          # 기다리는 신호의 상한. 넘으면 기다리지 않고 hold로 낸다(메모리 보호)
RETRY_AFTER = timedelta(seconds=5)          # 기다리던 신호의 발행이 실패했을 때 다시 해 볼 간격
# 옮기라고 낸 스트래글러가 계속 느리면(복구가 HOLD로 끝남) 이 간격으로, 이 횟수까지 새 사건으로 다시 낸다 (GPU-296)
STRAGGLER_AGAIN_AFTER = timedelta(minutes=10)
STRAGGLER_AGAIN_MAX = 2
NO_RECOVERY = ("hold", "none")              # 복구를 부르지 않는 action. 원인 사건으로 치지 않는다

# 처리 결과. classifier_alerts_total의 outcome 라벨 값
RESOLVED = "resolved"               # 꺼짐 알림
REJECTED = "rejected"               # 라벨 계약 위반
IGNORED = "ignored"                 # 이벤트를 만들지 않는 신호 (Xid 45, 종료 코드 0)
DISABLED = "disabled"               # 받지 않기로 한 종류의 신호 (ENABLED_SIGNALS)
DUPLICATE = "duplicate"             # 이미 낸 사건
PUBLISHED = "published"
INVALID = "invalid"                 # 스키마 검증 실패
PUBLISH_FAILED = "publish_failed"   # Kafka 전달 실패. 웹훅이 503을 돌려줘 Alertmanager가 다시 보낸다
DEFERRED = "deferred"               # Pod 종료. 30초 뒤 판정(그 작업의 노드가 죽는 중이면 노드 사건을 더 기다린다)
INTENDED = "intended"               # Pod 종료. 펜싱 · 사용자 중단
STALE = "stale_generation"          # Pod 종료. 옛 세대의 뒤늦은 종료
ABSORBED = "absorbed"               # Pod 종료 · 스팟 예고. 같은 작업 · 세대의 원인 사건(스팟은 먼저 낸 다른 노드의 예고)에 묶임
NO_JOBS = "no_jobs"                 # 사이트 · 사이트 정상화 · 노드 소실 · 스팟 예고. 그 클러스터(노드)에 돌던 작업이 없다(또는 전부 펜싱 · 중단 · 옛 세대)


def log(msg: str, **fields: Any) -> None:
    logger.info(json.dumps({"msg": msg, **fields}, ensure_ascii=False, default=str))


@dataclass
class Pending:
    s: Signal
    ctx: Context
    due: datetime
    received: datetime      # 이 알람을 처음 받은 시각. trace의 감지 · 분류 경계가 된다


class Pipeline:
    def __init__(self, rules: Rules, publisher: Publisher, enrich: Callable[[Signal], Context],
                 lifecycle: Lifecycle | None = None, signals: frozenset[str] | None = None,
                 node_check: Callable[[str, str, int], tuple[str, ...] | None] | None = None):
        # (사건, 알람 이름, 봉투 type, 알람을 처음 받은 시각, 대기했는가) → 발행한 사건을 trace로 내보낸다. app.py가 채운다. 없으면 안 낸다
        self.tracer: Callable[[dict[str, Any], str, str, datetime, bool], None] | None = None
        # 종료 신호가 오면 미리 물어 두고, 사건을 낼 때 답을 꺼내 조치를 정한다(model.py, _modelled). app.py가 채운다. 없으면 안 묻는다
        self.model: Recorder | None = None
        self.rules = rules
        self.signals = signals              # 받을 신호 종류. None이면 전부. 라우팅(Alertmanager)이 틀려도 여기서 막는다
        self.publisher = publisher
        self.enrich = enrich
        self.node_check = node_check        # (cluster, 작업, 세대) → 지금 Ready가 아닌 그 작업의 노드. 없으면 확인하지 않는다
        self.lifecycle = lifecycle or Lifecycle()   # 읽는 쪽이 없으면 healthy=False라 Pod 종료는 전부 hold
        self.dedup = dedup.Dedup()
        self.pending: list[Pending] = []
        # (job_id, generation) → 복구를 부르는 원인 사건의 신호 시각. 그 세대의 Pod 종료는 결과이지 새 사건이 아니다
        self.causes: dict[tuple[str, int], datetime] = {}
        # (job_id, generation) → 그 세대에 이미 낸 종료 사건의 (처음 낸 신호 종류, 시각, 낸 action들).
        # 다른 종류의 종료 신호는 같은 일을 두 번 보는 것이고, 같은 종류라도 action이 같으면 다른 랭크가 같이 죽은 것이다
        self.exits: dict[tuple[str, int], tuple[str, datetime, set[str]]] = {}
        # (job_id, generation, node) → 이미 낸 스트래글러 사건의 (마지막으로 낸 시각, 다시 낸 횟수).
        # 느린 동안 알람이 1분마다 다시 온다. hold로 낸 사건은 횟수를 상한으로 적어 다시 내지 않는다
        self.stragglers: dict[tuple[str, int, str], tuple[datetime, int]] = {}
        # (cluster, job_id, generation) → 원인 근거(site_evidence)를 실어 낸 사이트 사건의 (event_id, 신호 시각, cause)
        # 정상화(_site_recovered)를 내면 지운다 → 남아 있는 것 = 아직 정상화를 안 보낸 사건
        self.sites: dict[tuple[str, str | None, int | None], tuple[str, datetime, str]] = {}
        # (job_id, generation) → 스팟 예고로 처음 사건을 낸 (노드, 신호 시각). 같은 작업의 다른 노드 예고는 같은 회수다(_node_lost)
        self.spots: dict[tuple[str, int], tuple[str, datetime]] = {}
        self._lock = threading.Lock()       # 웹훅은 스레드 풀, 대기 처리는 타이머 스레드에서 돈다

        self.registry = CollectorRegistry()
        self.alerts = Counter("classifier_alerts", "받은 알람 수 (처리 결과별)", ["outcome"], registry=self.registry)
        self.rejected = Counter("classifier_signals_rejected", "라벨 계약 위반으로 버린 알람", registry=self.registry)
        self.unmatched = Counter("classifier_unmatched", "판정 표에 없어 hold로 낸 신호", registry=self.registry)
        self.invalid = Counter("classifier_events_invalid", "스키마 검증 실패로 내지 않은 이벤트", registry=self.registry)
        self.published = Counter("classifier_events_published", "발행한 이벤트",
                                 ["type", "category", "action"], registry=self.registry)
        self.model_verdicts = Counter("classifier_model_verdicts",
                                      "모델의 답이 있는 채로 낸 종료 사건 (판정 표의 category · 모델의 category · 줄 밖의 단서로 본 답)",
                                      ["rule", "model", "clue"], registry=self.registry)
        self.model_failed = Counter("classifier_model_failed", "모델의 답을 못 받은 물음 (사건은 판정 표대로 나간다)",
                                    registry=self.registry)
        # applied = 모델의 답으로 판정을 바꿨다 / unchanged = 답은 있었으나 표대로(모델이 모름 · 엇갈림 · 표가 이미 원인을 정함)
        # late = 낼 때까지 답이 안 왔다 / failed = 못 물었다. late가 많으면 MODEL_WAIT · 모델 요청 시간을 본다
        self.model_applied = Counter("classifier_model_applied", "낸 종료 사건에 모델의 답을 썼는가",
                                     ["outcome"], registry=self.registry)
        self.trace_failed = Counter("classifier_trace_export_failed", "보내지 못한 trace (판정 · 발행과는 무관)",
                                    registry=self.registry)
        # 0이면 Pod 종료 신호가 전부 hold로 나간다. 재시작 전까지 0으로 남는 경우도 있어 알람으로 봐야 한다
        Gauge("classifier_lifecycle_healthy", "job.lifecycle을 읽고 있는가 (1 = 읽는 중)",
              registry=self.registry).set_function(lambda: float(self.lifecycle.healthy))
        Gauge("classifier_pending_pod_exits", "판정을 기다리는 Pod 종료 신호",
              registry=self.registry).set_function(lambda: float(len(self.pending)))

    def handle(self, alert: dict[str, Any], now: datetime) -> str:
        with self._lock:
            outcome = self._handle(alert, now)
        self.alerts.labels(outcome).inc()
        return outcome

    def flush(self, now: datetime) -> None:
        """기한이 된 Pod 종료 신호를 판정한다. 타이머가 1초마다 부른다."""
        with self._lock:
            due = [p for p in self.pending if p.due <= now]
            for p in due:
                if self._asking(p.ctx) and now < p.received + MODEL_WAIT:   # 모델이 답하는 중이다. 다음 박자에 다시 본다
                    continue
                outcome = self._pod_exit(p.s, p.ctx, now, p.received)
                if outcome == PUBLISH_FAILED:       # 웹훅 응답은 이미 나갔다. 여기서 다시 해 본다
                    p.due = now + RETRY_AFTER
                    continue
                if outcome == DEFERRED:             # 그 작업의 노드가 죽는 중이다. 노드 사건이 오면 거기에 묶인다(_absorbable)
                    p.due = p.s.ts + NODE_WAIT
                    continue
                self.pending.remove(p)
                self.alerts.labels(outcome).inc()
            self.dedup.prune(now)
            self.lifecycle.prune(now)
            for key in [k for k, ts in self.causes.items() if ts < now - timedelta(seconds=dedup.KEEP_SECONDS)]:
                del self.causes[key]
            for key in [k for k, (_, ts, _) in self.exits.items() if ts < now - timedelta(seconds=dedup.KEEP_SECONDS)]:
                del self.exits[key]
            for key in [k for k, (ts, _) in self.stragglers.items() if ts < now - intended.KEEP]:
                del self.stragglers[key]
            for key in [k for k, (_, ts, _) in self.sites.items() if ts < now - intended.KEEP]:
                del self.sites[key]
            for key in [k for k, (_, ts) in self.spots.items() if ts < now - timedelta(seconds=dedup.KEEP_SECONDS)]:
                del self.spots[key]

    def restore(self, envelope: dict[str, Any]) -> None:
        """시작할 때 Kafka gpu.fault에서 읽은, 전에 낸 이벤트 1건을 기억에 되돌린다 (7절)."""
        try:
            if envelope.get("source") != SOURCE:
                raise ValueError(f"source={envelope.get('source')}")
            e = envelope["payload"]
            validate(e)
            ts = datetime.fromisoformat(e["ts"].replace("Z", "+00:00"))
            with self._lock:
                self.dedup.record(e["dedup_key"], e["suggested_action"])
                if e.get("site_evidence"):      # 토픽은 낸 순서대로라 끊김 → 정상화 순으로 온다
                    self._remember_site(e, ts)
                # 이득을 계산해 낸 사건만 고정한다(_straggler). 계산 못 한 hold는 중복 제거 기억(위)으로 충분하다
                if (e["source"] == "straggler" and e.get("straggler_evidence") and e["collector_healthy"]
                        and e["job_id"] and e["generation"] is not None and e["node"]):
                    key = (e["job_id"], e["generation"], e["node"])
                    at = datetime.fromisoformat(envelope["occurred_at"].replace("Z", "+00:00"))
                    last = self.stragglers.get(key)
                    self.stragglers[key] = (max(at, last[0]) if last else at,
                                            STRAGGLER_AGAIN_MAX if e["suggested_action"] == "hold"
                                            else last[1] + 1 if last else 0)
                if e["source"] == "spot" and e["job_id"] and e["generation"] is not None and e["node"]:
                    self.spots.setdefault((e["job_id"], e["generation"]), (e["node"], ts))   # 토픽은 낸 순서 → 첫 건이 남는다
                # 멈춤 사건은 source가 pod지만 종료가 아니라 원인이다(_stall). dedup_key의 코드로 구분한다
                if e["source"] != "pod" or e["dedup_key"].split("|")[1] == STALL_CODE:
                    self._remember_cause(e["job_id"], e["generation"], e["suggested_action"], ts)
                else:       # source=pod 가운데 대상이 「cluster/작업/g세대」인 것이 작업 실패 사건이다(Pod 이름에는 /가 없다)
                    self._remember_exit("job_failed" if "/" in e["dedup_key"].split("|")[0] else "pod_exit",
                                        e["job_id"], e["generation"], e["suggested_action"], ts)
        except (KeyError, TypeError, ValueError) as err:    # 분류기가 낸 v1 이벤트가 아니다. 기억에 넣지 않는다
            log("restore.skipped", reason=repr(err))

    def _handle(self, alert: dict[str, Any], now: datetime) -> str:
        try:
            s = parse_alert(alert, now)
        except RejectError as e:
            self.rejected.inc()
            log("signal.rejected", reason=str(e), labels=alert.get("labels"))
            return REJECTED
        if s is None:
            return RESOLVED
        if self.signals is not None and s.signal not in self.signals:
            log("signal.disabled", signal=s.signal, alert=s.alert, cluster=s.cluster)
            return DISABLED
        if self.rules.ignored(s):
            return IGNORED

        ctx = self.enrich(s)
        if s.signal == "site":
            return self._site(s, ctx, now)
        if s.signal == "site_recovered":
            return self._site_recovered(s, ctx, now)
        if s.signal in ("node_lost", "spot"):
            return self._node_lost(s, ctx, now)
        if s.signal == "straggler":
            return self._straggler(s, ctx, now)
        if s.signal == "stall":
            return self._stall(s, ctx, now)
        if s.signal not in EXIT_SIGNALS:
            return self._emit(s, ctx, now)
        if any(p.s == s for p in self.pending):             # Alertmanager 재전송
            return DEFERRED
        if self.model and ctx.job_id is not None and ctx.generation is not None:
            try:        # 미리 묻는다(큐에 넣기만 한다). 여기서 무슨 일이 나도 판정은 표대로 간다
                self.model.start(Asked(s.cluster, ctx.job_id, ctx.generation, s.ts))
            except Exception as e:
                self.model_failed.inc()
                log("model.failed", reason=repr(e), job_id=ctx.job_id)
        if now < s.ts + POD_EXIT_WAIT:
            if len(self.pending) >= MAX_PENDING:
                return self._emit(s, ctx, now, hold=True)
            self.pending.append(Pending(s, ctx, s.ts + POD_EXIT_WAIT, now))
            return DEFERRED
        if self._asking(ctx) and len(self.pending) < MAX_PENDING:   # 늦게 도착한 신호도 답을 MODEL_WAIT까지 기다린다(flush)
            self.pending.append(Pending(s, ctx, now, now))
            return DEFERRED
        outcome = self._pod_exit(s, ctx, now)
        if outcome == DEFERRED:
            self.pending.append(Pending(s, ctx, s.ts + NODE_WAIT, now))
        return outcome

    def _site(self, s: Signal, ctx: Context, now: datetime) -> str:
        """작업마다 사건 1건. 조회가 실패하면 job_id 없는 1건(컨트롤러가 HOLD → 사람이 본다).
        근거를 읽었으면(SITE_EVIDENCE) 원인을 정해 싣는다. 알람이 울리는 동안 재전송마다 다시 읽으므로 원인이 달라질 수 있다:
        조치가 달라지면 재판정으로 나간다(중복 제거). 「모르겠다」는 hold라서 먼저 낸 판정을 뒤집지 않는다.
        아직 정상화하지 않은 VPN 단절(self.sites, management_path)이 있는 작업 · 세대에 VPN 단절은 다시 내지 않는다: 회선이 붙으며
        Agent가 밀린 표본을 채우는 동안 알람이 계속 울리고 event_ts(마지막 표본 시각)만 밀려 새 키가 된다(12/11 14:48:20 → 14:57:05).
        또 내면 기억이 둘째 사건으로 바뀌어 정상화가 그것만 닫고 첫 HOLD가 남는다. VPN 단절은 늘 hold라 막아도 잃는 판정이 없다.
        다른 원인은 막지 않는다: EKS 장애도 처음엔 job.lifecycle을 못 읽어 hold로 냈다가 대피로 바뀌어야 할 수 있다."""
        if ctx.site is not None:
            ctx = replace(ctx, site_evidence=self.rules.site_evidence(ctx.site))
        if ctx.jobs is None:
            return self._emit(s, ctx, now)
        jobs = [(job, gen) for job, gen in ctx.jobs
                if gen is None or not (self.lifecycle.intended(job, gen) or (self.lifecycle.latest(job) or 0) > gen)]
        if not jobs:
            log("site.no_jobs", cluster=s.cluster, found=len(ctx.jobs))
            return NO_JOBS
        # job.lifecycle을 못 읽으면 위 거르기가 비어 있다 → 취소된 작업을 되살리지 않게 hold (Pod 종료와 같은 기준)
        hold = not self.lifecycle.healthy
        cause = (ctx.site_evidence or {}).get("cause")
        outcomes = []
        for job, gen in jobs:
            known = self.sites.get((s.cluster, job, gen))
            if cause == "management_path" and known is not None and known[2] == cause:
                log("site.still_down", cluster=s.cluster, job_id=job, generation=gen, event_id=known[0], cause=cause)
                outcomes.append(DUPLICATE)
                continue
            outcomes.append(self._emit(s, replace(ctx, job_id=job, generation=gen, jobs=None), now, hold=hold))
        # 하나라도 못 냈으면 Alertmanager가 다시 보내게 한다. 이미 낸 작업은 그때 duplicate로 걸러진다
        for outcome in (PUBLISH_FAILED, PUBLISHED):
            if outcome in outcomes:
                return outcome
        return outcomes[0]

    def _site_recovered(self, s: Signal, ctx: Context, now: datetime) -> str:
        """끊겼던 클러스터의 지표가 다시 온다. 그 클러스터로 낸 사이트 사건(self.sites)마다 정상화 사건 1건.
        이미 새 세대로 옮겨졌거나 의도된 종료가 온 작업은 내지 않고 잊는다(정상화할 것이 없다).
        예외: VPN 단절(management_path)로 낸 hold는 펜싱(job.fenced)으로 멈춘 것만으로는 빼지 않는다. 컨트롤러가 VPN 단절 때
        세대를 올려 학습을 멈추고 정상화를 받아 다시 시작할 수 있어, 멈췄다고 빼면 재개 신호가 사라진다(GPU-220).
        사용자가 중단했거나 더 새 세대가 실제로 제출된 작업은 VPN 단절이어도 내지 않는다.
        VPN 단절로 낸 hold는 AWS가 터널 UP을 보일 때까지 내지 않는다: 컨트롤러는 터널 UP을 실은 정상화만 받는데(K8s vpn_hold.py),
        AWS 반영이 지표보다 약 80초 늦어 지표가 돌아온 즉시 내면 터널 0이 실린다(12/11 실측 → vpn_recovery_evidence_invalid).
        알람은 10분 동안 다시 오지만, 낸 것은 기억에서 지워 한 번만 나간다. 못 낸 것 · 기다리는 것은 남아 다음 재전송 때 다시 해 본다."""
        if ctx.site is None:        # 근거를 읽지 않는 설정(SITE_EVIDENCE 꺼짐)이면 정상화할 사건도 낸 적이 없다
            return NO_JOBS
        evidence = self.rules.site_evidence(ctx.site)
        del evidence["cause"]       # 원인은 끊김 사건의 것이다. 정상화에는 그때의 값만 싣는다
        tunnel_up = self.rules.site_back(ctx.site)      # 버튼(VPN 상태 재확인)과 같은 기준. 근거가 낡았으면 None
        outcomes, waiting = [], []
        for (cluster, job, gen), (event_id, _, cause) in list(self.sites.items()):
            if cluster != s.cluster:
                continue
            stopped = self.lifecycle.cancelled if cause == "management_path" else self.lifecycle.intended
            if job and gen is not None and (stopped(job, gen) or (self.lifecycle.latest(job) or 0) > gen):
                del self.sites[(cluster, job, gen)]
                continue
            if cause == "management_path" and not tunnel_up:
                waiting.append(job)
                continue
            running = None if job is None or ctx.jobs is None else (job, gen) in ctx.jobs
            recovered = {**evidence, "state": "recovered", "recovers_event_id": event_id, "job_running": running}
            outcomes.append(self._emit(s, replace(ctx, job_id=job, generation=gen, jobs=None, site_evidence=recovered), now))
        if waiting:
            log("site_recovered.waiting_tunnel", cluster=s.cluster, jobs=waiting,
                vpn_tunnels_up=evidence["vpn_tunnels_up"], aws_observed_at=evidence["aws_observed_at"])
        if not outcomes:
            return DEFERRED if waiting else NO_JOBS
        for outcome in (PUBLISH_FAILED, PUBLISHED):
            if outcome in outcomes:
                return outcome
        return outcomes[0]

    def _node_lost(self, s: Signal, ctx: Context, now: datetime) -> str:
        """노드 소실 · 스팟 회수 예고. 그 노드에서 돌던 작업의 사건 1건. 작업이 없던 노드면 내지 않는다.
        조회가 실패했거나 작업이 여럿이면 job_id 없는 1건(컨트롤러가 HOLD → 사람이 본다).
        노드 소실은 같은 작업의 다른 노드도 사라지면 노드마다 1건씩 나간다(11/24 결정. 둘째 건부터는 컨트롤러가 HOLD `other`로 기록한다).
        스팟 예고는 작업 · 세대마다 1건: 회수는 여러 노드에 한꺼번에 오고(12/10 eks-b 4대 → 사건 4건 → HOLD 4건),
        회수 대상 노드는 AWS가 cordon하므로 첫 건만 내도 새 세대가 그 노드로 가지 않는다. 첫 노드의 재전송은 그대로 중복 제거로 간다."""
        if ctx.jobs is None or len(ctx.jobs) > 1:
            return self._emit(s, replace(ctx, jobs=None), now)
        if not ctx.jobs:
            log(f"{s.signal}.no_jobs", cluster=s.cluster, node=s.node)
            return NO_JOBS
        (job, gen), = ctx.jobs
        if gen is not None and self.lifecycle.intended(job, gen):
            return INTENDED
        if gen is not None and (self.lifecycle.latest(job) or 0) > gen:
            return STALE
        first = self.spots.get((job, gen)) if s.signal == "spot" else None
        if first and first[0] != s.node:
            log("spot.grouped", cluster=s.cluster, node=s.node, job_id=job, generation=gen, first_node=first[0])
            return ABSORBED
        # job.lifecycle을 못 읽으면 위 거르기가 비어 있다 → 취소된 작업을 되살리지 않게 hold (Pod 종료와 같은 기준)
        outcome = self._emit(s, replace(ctx, job_id=job, generation=gen, jobs=None), now, hold=not self.lifecycle.healthy)
        if s.signal == "spot" and gen is not None and outcome in (PUBLISHED, DUPLICATE):
            self.spots.setdefault((job, gen), (s.node, s.ts))
        return outcome

    def _straggler(self, s: Signal, ctx: Context, now: datetime) -> str:
        """작업 · 세대 · 노드마다 1건. 이득을 계산해 낸 뒤에는 남은 스텝이 줄어 판정이 달라져도 다시 내지 않는다
        (옮기는 중에 hold로 뒤집히면 안 된다. 이득은 처음 판정할 때가 가장 크다).
        예외: 옮기라고 낸 뒤 STRAGGLER_AGAIN_AFTER가 지나도 같은 세대가 느리고 여전히 옮길 만하면 새 사건으로 다시 낸다
        (STRAGGLER_AGAIN_MAX번까지). 복구가 HOLD로 끝났는지는 모른다 — 시간만 본다.
        계산하지 못하고 낸 hold(진행률 · step 시간 · 수집 경로 · job.lifecycle을 모름)는 고정하지 않는다:
        다음 알람(1분 뒤)에 다시 계산해 판정이 달라지면 재분류로 나간다(같으면 중복 제거가 거른다)."""
        if self.lifecycle.intended(s.job_id, s.generation):
            return INTENDED
        if (self.lifecycle.latest(s.job_id) or 0) > s.generation:
            return STALE
        key = (s.job_id, s.generation, s.node)
        last = self.stragglers.get(key)
        if last and (now - last[0] < STRAGGLER_AGAIN_AFTER or last[1] >= STRAGGLER_AGAIN_MAX):
            return DUPLICATE
        duration = max(0, int((now - s.ts).total_seconds()))
        remaining = self.lifecycle.remaining_steps(s.job_id, s.generation)
        evidence, worth = self.rules.straggler_evidence(s.node, duration, remaining, ctx.step_seconds)
        if last:
            if not (worth and ctx.collector_healthy and self.lifecycle.healthy):
                return DUPLICATE
            # ts를 지금으로 바꿔 낸다: dedup_key의 시각이 달라져 중복 제거에 안 걸리고 컨트롤러가 새 사건으로 본다
            outcome = self._emit(replace(s, ts=now), replace(ctx, evidence=evidence), now)
            if outcome == PUBLISHED:
                self.stragglers[key] = (now, last[1] + 1)
                log("straggler.again", job_id=s.job_id, generation=s.generation, node=s.node, again=last[1] + 1)
            return outcome
        if evidence is None:
            log("straggler.gain_unknown", job_id=s.job_id, generation=s.generation, node=s.node,
                remaining_steps=remaining, step_seconds=ctx.step_seconds)
        # job.lifecycle을 못 읽으면 위 거르기가 비어 있다 → 취소된 작업을 옮기지 않게 hold (Pod 종료와 같은 기준)
        outcome = self._emit(s, replace(ctx, evidence=evidence, worth=worth), now, hold=not self.lifecycle.healthy)
        if outcome in (PUBLISHED, DUPLICATE) and evidence and ctx.collector_healthy and self.lifecycle.healthy:
            self.stragglers[key] = (now, 0 if worth else STRAGGLER_AGAIN_MAX)
        return outcome

    def _stall(self, s: Signal, ctx: Context, now: datetime) -> str:
        """학습 멈춤. 작업 · 세대마다 1건(멈춘 동안 알람이 1분마다 다시 온다 — 같은 event_ts라 중복 제거가 거른다).
        그 세대에 이미 다른 사건을 냈거나 종료 신호가 판정을 기다리는 중이면 내지 않는다: 멈춤은 그 장애의 한 모습이고,
        종료 신호 쪽이 원인(메모리 부족 · 코드 오류)을 더 잘 안다. 낸 뒤에는 원인 사건으로 기억되어, 컨트롤러가
        그 작업을 내리며 생기는 Pod 종료가 새 사건이 되지 않는다(_pod_exit)."""
        if self.lifecycle.intended(s.job_id, s.generation):
            return INTENDED
        if (self.lifecycle.latest(s.job_id) or 0) > s.generation:
            return STALE
        key = (s.job_id, s.generation)
        if key in self.exits or self.causes.get(key, s.ts) != s.ts:     # causes의 시각이 같으면 이 멈춤 자신이다 → 중복 제거로
            return ABSORBED
        if any((p.ctx.job_id, p.ctx.generation) == key for p in self.pending):
            return ABSORBED
        # job.lifecycle을 못 읽으면 위 거르기가 비어 있다 → 취소된 작업을 되살리지 않게 hold (Pod 종료와 같은 기준)
        return self._emit(s, ctx, now, hold=not self.lifecycle.healthy)

    def _pod_exit(self, s: Signal, ctx: Context, now: datetime, received: datetime | None = None) -> str:
        """대기가 끝난 Pod 종료 · 작업 실패 신호 (4절 표). received = 기다렸던 신호면 처음 받은 시각."""
        if ctx.job_id is None or ctx.generation is None:
            return self._emit(s, ctx, now, hold=True, received=received)    # 어느 작업인지 몰라 확인할 수 없다
        if self.lifecycle.intended(ctx.job_id, ctx.generation):
            return INTENDED
        if (self.lifecycle.latest(ctx.job_id) or 0) > ctx.generation:
            return STALE
        if (ctx.job_id, ctx.generation) in self.causes:
            return ABSORBED
        other = self.exits.get((ctx.job_id, ctx.generation))
        if other is not None and other[0] != s.signal:      # Pod 종료와 작업 실패가 같은 일을 가리킨다. 먼저 낸 쪽만 사건
            return ABSORBED
        # 그 작업의 노드가 죽는 중이면 이 종료는 결과다. 여기서 restart_in_place를 내면 죽은 노드에 다시 제출된다(11/26 노드 종료 시험).
        # 노드 소실 사건을 기다리고, 끝까지 안 오면(작업을 특정 못 했거나 hold로 나감) 사람이 보게 hold로 낸다.
        # 조회 실패(None)는 확인하지 못한 것이라 지금까지처럼 판정한다
        dying = self.node_check(s.cluster, ctx.job_id, ctx.generation) if self.node_check else None
        if dying:
            if now < s.ts + NODE_WAIT:
                log("exit.waiting_node_lost", alert=s.alert, job_id=ctx.job_id, generation=ctx.generation, nodes=dying)
                return DEFERRED
            return self._emit(s, ctx, now, hold=True, received=received)
        return self._emit(s, ctx, now, hold=not self.lifecycle.healthy, received=received)

    def _emit(self, s: Signal, ctx: Context, now: datetime, hold: bool = False,
              received: datetime | None = None) -> str:
        v = self.rules.judge(s, ctx.collector_healthy, oom=ctx.oom, worth=ctx.worth, evicted=ctx.evicted,
                             rebalanced=ctx.rebalanced, code_error=ctx.code_error, node_oom=ctx.node_oom,
                             site_cause=(ctx.site_evidence or {}).get("cause"))
        if hold:
            v = self.rules.hold(v)
        if not v.matched:
            self.unmatched.inc()
            log("signal.unmatched", alert=s.alert, xid=s.xid, node=s.node, log_line=s.log_line)
        rule, (v, ctx, used, answer) = v, self._modelled(s, v, ctx)

        d = self.dedup.decide(dedup_target(s, ctx), dedup_code(s), s.ts, v.action)
        if d.kind == dedup.DUPLICATE:
            return DUPLICATE
        # 한 작업의 랭크들이 같이 죽으면 Pod마다 신호가 온다(대상이 Pod라 위 중복 제거에 안 걸린다). 같은 조치를 두 번 내지 않는다.
        # action이 다르면 낸다: 한 랭크는 메모리 부족(refuse), 다른 랭크는 그 여파(restart_in_place)일 때 refuse가 묻히면 안 된다
        if s.signal in EXIT_SIGNALS and v.action in self.exits.get((ctx.job_id, ctx.generation), ("", now, ()))[2]:
            log("exit.absorbed", alert=s.alert, pod=s.pod, job_id=ctx.job_id, generation=ctx.generation, action=v.action)
            return ABSORBED

        outcome, event = self._send(s, v, ctx, d.key, d.kind, self._absorbable(s, ctx, v), now, received)
        if event and used:
            self.model_applied.labels(used).inc()
            if answer:
                self.model_verdicts.labels(rule.category, answer.category, answer.clue).inc()
            if used == "applied":
                # 모델이 정한 판정은 hold여도 기억한다: 같은 세대의 다른 랭크 · 작업 실패 신호가 같은 사건을 또 내지 않게(위 exit.absorbed, _pod_exit)
                self.exits.setdefault((ctx.job_id, ctx.generation), (s.signal, s.ts, set()))[2].add(v.action)
            log("model.applied", outcome=used, event_id=event["event_id"], job_id=ctx.job_id, generation=ctx.generation,
                rule_category=rule.category, rule_action=rule.action, category=v.category, action=v.action,
                model_category=answer and answer.category, confidence=answer and answer.confidence, clue=answer and answer.clue)
        return outcome

    def _asking(self, ctx: Context) -> bool:
        return bool(self.model and ctx.job_id is not None and ctx.generation is not None
                    and self.model.answer(ctx.job_id, ctx.generation) == ASKING)

    def _modelled(self, s: Signal, v: Verdict, ctx: Context) -> tuple[Verdict, Context, str | None, Answer | None]:
        """종료 사건의 판정에 모델의 답을 반영한다. (판정, 보강, 쓴 결과, 답). 쓴 결과 = applied · unchanged · late · failed, 안 물었으면 None.
        확인하지 못해 hold로 낮춘 판정(job.lifecycle을 못 읽음 · 노드가 죽는 중)은 표의 「재시작」이 아니라서 안 바뀐다(rules.modelled).
        그 세대에 이미 표대로 낸 판정도 뒤집지 않는다."""
        if not self.model or s.signal not in EXIT_SIGNALS or ctx.job_id is None or ctx.generation is None:
            return v, ctx, None, None
        answer = self.model.answer(ctx.job_id, ctx.generation)
        if not isinstance(answer, Answer):
            return v, ctx, "late" if answer == ASKING else "failed", None
        already = v.action in self.exits.get((ctx.job_id, ctx.generation), ("", s.ts, ()))[2]
        new = None if already else self.rules.modelled(v, answer.category, answer.confidence, answer.clue)
        if new is None:
            return v, ctx, "unchanged", answer
        # 모델이 고른 줄을 사건에 싣는다(사용자 화면 · HOLD를 보는 사람이 읽는다). 단서만으로 정했으면 줄이 없다
        return new, replace(ctx, log_line=answer.raw_line or ctx.log_line), "applied", answer

    def republish(self, s: Signal, ctx: Context, now: datetime, recheck: tuple[str, str]) -> tuple[str, str | None]:
        """HOLD 증거 재조회(recheck.py)가 다시 찾은 지난 실패를 새 사건으로 낸다. (처리 결과, 낸 사건의 event_id).
        recheck = (요청 ID, 원본 사건 ID). 사건에 실어 어느 요청의 답인지 따라갈 수 있게 한다.
        중복 제거를 건너뛴다: 같은 실패로 이미 낸 사건이 있어도 운영자가 다시 조사하라고 한 것이다. 같은 요청을 두 번 받지 않는 것은 받는 쪽이 한다.
        dedup_key는 같은 실패의 먼저 낸 사건과 같게 둔다(측정 뷰가 한 건으로 센다). event_id는 새로 만든다.
        hold로는 내지 않는다: 확인하지 못했다는 사건을 다시 보내도 HOLD가 그대로다 → (HOLD, None)."""
        with self._lock:
            v = self.rules.judge(s, ctx.collector_healthy, oom=ctx.oom, worth=ctx.worth, evicted=ctx.evicted,
                                 rebalanced=ctx.rebalanced, code_error=ctx.code_error, node_oom=ctx.node_oom)
            if v is None or v.action == dedup.HOLD:
                return dedup.HOLD, None
            key = self.dedup.decide(dedup_target(s, ctx), dedup_code(s), s.ts, v.action).key
            outcome, event = self._send(s, v, ctx, key, dedup.NEW, [], now, None, recheck)
            return outcome, event["event_id"] if event else None

    def recover_site(self, s: Signal, ctx: Context, now: datetime, recheck: tuple[str, str],
                     job_id: str, generation: int) -> tuple[str, str | None]:
        """VPN 상태 재확인(recheck.py)이 사이트가 돌아온 것을 확인했을 때, 요청이 가리킨 원본의 정상화 사건을 낸다.
        (처리 결과, 낸 사건의 event_id). recheck = (요청 ID, 원본 사건 ID). recovers_event_id = 원본 사건 ID.
        원본을 기억하지 않아도 낸다(재시작 · 1시간 넘은 단절로 잊었을 수 있다). 원본이 실제 VPN HOLD인지는 받는 쪽이 확인한다.
        중복 제거를 건너뛴다: 자동 정상화가 이미 나갔어도 운영자가 다시 확인하라고 한 것이라 새 event_id로 낸다."""
        evidence = self.rules.site_evidence(ctx.site)
        del evidence["cause"]
        running = None if ctx.jobs is None else (job_id, generation) in ctx.jobs
        recovered = {**evidence, "state": "recovered", "recovers_event_id": recheck[1], "job_running": running}
        ctx = replace(ctx, job_id=job_id, generation=generation, jobs=None, site_evidence=recovered)
        with self._lock:
            v = self.rules.judge(s, True)
            key = self.dedup.decide(dedup_target(s, ctx), dedup_code(s), s.ts, v.action).key
            outcome, event = self._send(s, v, ctx, key, dedup.NEW, [], now, None, recheck)
            return outcome, event["event_id"] if event else None

    def _send(self, s: Signal, v: Verdict, ctx: Context, key: str, kind: str, absorbed: list[Pending],
              now: datetime, received: datetime | None,
              recheck: tuple[str, str] | None = None) -> tuple[str, dict[str, Any] | None]:
        """사건을 조립해 내고, 낸 것을 기억한다. (처리 결과, 낸 사건). 못 냈으면 사건은 None."""
        correlated = [{"alert": p.s.alert, "source": p.s.source, "ts": iso_z(p.s.ts)} for p in absorbed]
        event = build(s, v, ctx, key, correlated, recheck)
        try:
            env = self.publisher.publish(event, kind, now)
        except InvalidEvent as e:
            self.invalid.inc()
            log("event.invalid", reason=str(e), event=event)
            return INVALID, None
        except Exception as e:      # Kafka 전달 실패. 기억하지 않으므로 재전송 때 다시 시도한다
            log("event.publish_failed", reason=str(e), dedup_key=key)
            return PUBLISH_FAILED, None

        self.dedup.record(key, v.action)
        if ctx.site_evidence:
            self._remember_site(event, s.ts)
        if s.signal in EXIT_SIGNALS:
            self._remember_exit(s.signal, ctx.job_id, ctx.generation, v.action, s.ts)
        else:
            self._remember_cause(ctx.job_id, ctx.generation, v.action, s.ts)
        for p in absorbed:
            self.pending.remove(p)
            self.alerts.labels(ABSORBED).inc()
        self.published.labels(env["type"], v.category, v.action).inc()
        log("event.published", event_id=event["event_id"], type=env["type"], dedup_key=key,
            category=v.category, action=v.action, node=event["node"], job_id=ctx.job_id, correlated=len(correlated))
        if self.tracer:
            try:        # trace는 덤이다. 여기서 무슨 일이 나도 발행 결과를 바꾸지 않는다
                self.tracer(event, s.alert, env["type"], received or now, received is not None)
            except Exception as e:
                self.trace_failed.inc()
                log("trace.failed", reason=repr(e), event_id=event["event_id"])
        return PUBLISHED, event

    def _absorbable(self, s: Signal, ctx: Context, v: Verdict) -> list[Pending]:
        """이 사건이 원인이면, 기다리고 있던 같은 작업 · 세대의 Pod 종료를 함께 묶는다."""
        if s.signal in EXIT_SIGNALS or v.action in NO_RECOVERY or ctx.job_id is None:
            return []
        return [p for p in self.pending if (p.ctx.job_id, p.ctx.generation) == (ctx.job_id, ctx.generation)]

    def _remember_site(self, event: dict[str, Any], ts: datetime) -> None:
        """근거를 실어 낸 사이트 사건을 기억하고, 정상화 사건이면 그 원본을 지운다. 재시작 복원(restore)도 이것으로 넣는다."""
        key, evidence = (event["cluster"], event["job_id"], event["generation"]), event["site_evidence"]
        if evidence["state"] == "down":
            self.sites[key] = (event["event_id"], ts, evidence["cause"])
        elif self.sites.get(key, ("",))[0] == evidence["recovers_event_id"]:
            del self.sites[key]

    def _remember_cause(self, job_id: str | None, generation: int | None, action: str, ts: datetime) -> None:
        if job_id is not None and generation is not None and action not in NO_RECOVERY:
            self.causes[(job_id, generation)] = ts

    def _remember_exit(self, signal: str, job_id: str | None, generation: int | None, action: str, ts: datetime) -> None:
        if job_id is not None and generation is not None and action not in NO_RECOVERY:
            self.exits.setdefault((job_id, generation), (signal, ts, set()))[2].add(action)
