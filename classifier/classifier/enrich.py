"""신호에 없는 값을 Mimir에서 채운다 (docs/fault-event.md 2절 job_id · collector_healthy).
작업 실패(job_failed)만 Loki도 본다: 죽은 Pod가 지워져 지표에 없으므로 trainer 로그에서 죽은 노드를 찾는다(GPU-288).
작업 실패는 그 작업의 Pod가 쫓겨났는지(Evicted)도 본다: 쫓겨난 Pod는 로그에 원인 줄을 남기지 않는다(GPU-191).
Pod 종료 · 작업 실패는 같은 로그에서 GPU 메모리 부족 줄도 찾는다. 있으면 재시도 없이 실패로 확정한다(GPU-222).
작업 실패는 그 노드 커널 로그에서 컨테이너 메모리 부족 줄도 찾는다: 죽은 Pod가 지워져 종료 사유(OOMKilled)를 못 본 경우다(GPU-222).

EKS API를 부르지 않는다. 각 클러스터의 kube-state-metrics · up 지표가 remote_write로 Mimir에 와 있다.
스트래글러만 step 시간 두 개(지금 · 느려지기 직전)를 더 본다: 옮겨서 얻는 이득 계산에 쓴다(GPU-296).

조회가 실패하면 모르는 값으로 둔다: collector_healthy=false(→ hold), job_id=null(→ 컨트롤러가 HOLD), node=null, oom=false,
step_seconds=None(→ hold).
"""
from __future__ import annotations

import json
import re
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from .event import Context
from .pipeline import log
from .signals import Signal

UNKNOWN_AZ = "unknown"
# 노드의 수집 경로. 셋 다 up == 1이어야 살아 있다고 본다. 에이전트가 죽으면 up 자체가 끊겨 결과가 비므로 false가 된다
COLLECTOR_JOBS = ("prometheus-agent", "otel-gateway", "fluent-bit")
# 커널 로그 경로는 PCI 주소만 안다. g4dn은 노드당 GPU 1장이라 노드로 UUID를 찾는다
# TODO(EKS 테스트): dcgm-exporter 지표의 라벨 이름(node · UUID)을 실제 값으로 확인
GPU_METRIC = "DCGM_FI_DEV_GPU_TEMP"

# torchrun이 자기 학습 프로세스가 죽었을 때 남기는 줄. 랭크마다 Pod가 따로 torchrun을 돌려 죽은 Pod의 로그에만 있다
FAILED_LINE = "failed (exitcode"
# PyTorch가 GPU 메모리를 못 잡았을 때 남기는 줄(torch.OutOfMemoryError: CUDA out of memory. Tried to allocate …).
# TODO(EKS 주입 ⑥): 실제 줄 원문으로 확인. 지금은 PyTorch 버전이 달라도 같은 부분만 본다
OOM_LINE = "CUDA out of memory"
# 컨테이너가 메모리 한도를 넘어 커널이 죽였을 때 그 노드 커널 로그에 남는 줄. cgroup 경로에 Pod UID가 있다(12/01 주입 ⑥ 원문):
#   oom-kill:constraint=CONSTRAINT_MEMCG,…,oom_memcg=/kubepods.slice/…/kubepods-burstable-pod6dfe8f6f_e560_….slice/cri-containerd-….scope,…
# 바로 뒤에 찍히는 「Memory cgroup out of memory: Killed process …」 줄에는 Pod를 가리키는 값이 없어 쓰지 않는다
KERNEL_OOM_LINE = "oom-kill:constraint=CONSTRAINT_MEMCG"
# CONSTRAINT_NONE = 한도가 아니라 노드 전체 메모리가 바닥나 죽인 것. 한도 줄이 없을 때만 따로 찾는다(GPU-222, 12/14).
# TODO(EKS 주입): 이 줄에도 Pod UID(task_memcg=…pod<uid>…)가 찍히는지 실제 줄로 확인. 안 찍히면 못 찾고 지금처럼 판정한다
KERNEL_NODE_OOM_LINE = "oom-kill:constraint=CONSTRAINT_NONE"
# 파이썬 트레이스백의 마지막 줄(예외 종류: 문구). torchrun이 붙이는 「[rank0]: 」 머리말을 허용한다. 「raise …」 줄은 들여쓰기 때문에 안 걸린다.
# Loki(RE2)와 파이썬이 같은 식을 쓴다. 12/04 실제 줄: 「[rank0]: RuntimeError: Failed to find C compiler. …」 (GPU-356)
EXCEPTION_LINE = r"^(\[rank[0-9]+\]: )?([A-Za-z_][A-Za-z0-9_.]*(Error|Exception))(:|$)"
# 이 예외는 종류만으로 학습 코드 · 환경 문제다. 다시 띄워도 같은 줄에서 죽는다 → 진행 여부와 상관없이 refuse
CODE_ERRORS = frozenset({"SyntaxError", "IndentationError", "ImportError", "ModuleNotFoundError", "NameError",
                         "UnboundLocalError", "TypeError", "AttributeError", "KeyError", "IndexError"})
# 첫 세대가 한 step도 못 갔어도 코드 오류로 보지 않는 것: 다시 띄우면 풀릴 수 있는 통신 · 연결 쪽과, 다른 랭크가 죽은 결과로 찍히는 줄
NOT_CODE_ERRORS = frozenset({"ChildFailedError", "DistBackendError", "DistNetworkError", "TimeoutError",
                             "ConnectionError", "ConnectionResetError", "ConnectionRefusedError",
                             "ConnectionAbortedError", "BrokenPipeError"})
NOT_CODE_WORDS = ("NCCL", "CUDA")       # 줄에 이 말이 있으면 통신 · GPU 쪽이다(Xid · 메모리 부족 · 기존 Pod 종료 경로가 맡는다)
POD_UID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
# 로그 줄은 작업 실패(신호 시각)보다 앞선다(11/25 실측 8 ~ 45초). 뒤쪽 여유는 노드 시계 차이
LOG_BEFORE, LOG_AFTER = timedelta(minutes=10), timedelta(minutes=1)
# 스트래글러의 「정상 step 시간」을 재는 창의 끝 = 느려진 시각(알람이 pending이 된 시각)보다 이만큼 앞.
# 랭크 계산 시간은 프로파일된 step에서만 갱신되고 수집 · 룰 평가(각 15초)도 거쳐서, 알람이 본 시각보다 조금 먼저 느려졌다
STEP_NORMAL_BEFORE = timedelta(minutes=1)
# 재조회(recheck.py)가 지난 실행을 찾아 거슬러 올라가는 범위. job.lifecycle 기억(intended.KEEP)과 같다:
# 그보다 오래된 실행은 중단 · 펜싱됐는지도 알 수 없다
RECHECK_LOOKBACK = "24h"
RECHECK_ALERT = "HoldRecheck"       # 재조회로 만든 신호의 알람 이름 자리. 실제 알람 룰은 아니다
VPN_RECHECK_ALERT = "VpnRecheck"    # VPN 상태 재확인으로 만든 신호의 알람 이름 자리. 실제 알람 룰은 아니다
# VPN 상태 재확인이 「지표가 다시 들어온다」고 보는 기준. 정상화 알람 FailoverSiteRecovered와 같다(최근 1분 표본 3개 이상)
SITE_BACK_SAMPLES = 3
SITE_EVIDENCE_JOB = "site-evidence-exporter"    # 근거 지표의 출처를 고정한다(Agent scrape 잡 이름). 바꾸면 같이
MANAGER_CLUSTER = "onprem-manager"  # JobSet이 있는 곳. 룰 FailoverJobFailed와 같은 값
# 「느린 step 시간」을 재는 창 = 느려진 시각부터 지금까지(이 범위 안에서). 고정 5분으로 재면 알람이 3분 만에 올 때
# 창에 정상 구간이 섞이고, step 수는 정상 쪽이 훨씬 많아 평균이 정상 값 쪽으로 끌려간다(이득이 작게 계산된다, GPU-296)
STEP_SLOW_MIN, STEP_SLOW_MAX = timedelta(minutes=1), timedelta(minutes=5)

Query = Callable[[str, datetime | None], list[dict[str, Any]]]
# (LogQL, 시작, 끝) → 그 구간에서 가장 먼저 찍힌 줄의 (스트림 라벨, 줄). 없으면 None
Logs = Callable[[str, datetime, datetime], "tuple[dict[str, str], str] | None"]


def _q(value: str) -> str:
    """PromQL 문자열 안에 넣을 라벨 값. 따옴표 · 역슬래시가 식을 깨지 못하게 한다."""
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def mimir_query(base_url: str, timeout: float = 3.0) -> Query:
    """instant query. 결과의 metric 라벨 묶음과 값을 돌려준다."""
    url = base_url.rstrip("/") + "/prometheus/api/v1/query"

    def query(expr: str, at: datetime | None = None) -> list[dict[str, Any]]:
        params = {"query": expr}
        if at is not None:
            params["time"] = f"{at.timestamp():.3f}"
        with urllib.request.urlopen(f"{url}?{urllib.parse.urlencode(params)}", timeout=timeout) as r:
            body = json.load(r)
        if body.get("status") != "success":
            raise RuntimeError(f"Mimir: {body.get('error')}")
        return [{**x["metric"], "__value__": float(x["value"][1])} for x in body["data"]["result"]]

    return query


def _earliest(body: dict[str, Any]) -> tuple[dict[str, str], str] | None:
    """Loki query_range 응답에서 가장 이른 줄. 여러 Pod에 줄이 있으면 스트림이 여럿이다."""
    lines = [(int(ts), stream["stream"], line) for stream in body["data"]["result"] for ts, line in stream["values"]]
    if not lines:
        return None
    _, labels, line = min(lines, key=lambda x: x[0])
    return labels, line


def loki_first_line(base_url: str, timeout: float = 3.0) -> Logs:
    url = base_url.rstrip("/") + "/loki/api/v1/query_range"

    def first_line(query: str, start: datetime, end: datetime) -> tuple[dict[str, str], str] | None:
        params = {"query": query, "start": f"{start.timestamp():.0f}", "end": f"{end.timestamp():.0f}",
                  "direction": "forward", "limit": "1"}
        with urllib.request.urlopen(f"{url}?{urllib.parse.urlencode(params)}", timeout=timeout) as r:
            body = json.load(r)
        if body.get("status") != "success":
            raise RuntimeError(f"Loki: {body.get('error')}")
        return _earliest(body)

    return first_line


class Enricher:
    def __init__(self, query: Query, logs: Logs | None = None,
                 clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc), site_evidence: bool = False):
        self.query = query
        self.site_evidence = site_evidence      # 사이트 신호에 터널 · 인스턴스 근거를 읽어 붙인다(GPU-220). 기본 꺼짐
        self.clock = clock
        self.logs = logs        # 없으면 작업 실패 사건은 노드 없이 나간다

    def __call__(self, s: Signal) -> Context:
        if s.signal == "site":      # 클러스터가 통째로 안 보인다. 끊기기 전 마지막 지표로 그때 돌던 작업만 찾는다
            return Context(az=UNKNOWN_AZ, collector_healthy=False, jobs=self._cluster_jobs(s),
                           site=self._site_readings(s) if self.site_evidence else None)
        if s.signal == "site_recovered":    # 지표가 다시 온다. 지금 그 클러스터에서 도는 작업과 지금의 터널 · 인스턴스 값
            return Context(az=UNKNOWN_AZ, collector_healthy=True, jobs=self._cluster_jobs(s, alive=True),
                           site=self._site_readings(s) if self.site_evidence else None)
        if s.signal == "node_lost":     # 노드가 사라졌다. 그 노드의 Fluent Bit이 꺼진 건 당연하니 클러스터 수집 경로만 본다
            return Context(az=self._az(s, at=s.ts), collector_healthy=self._collector_healthy(s, node_path=False),
                           jobs=self._cluster_jobs(s, node=s.node))
        if s.signal == "spot":      # 예고만 왔고 노드는 아직 살아 있다. 예고 시각에 그 노드에서 돌고 있는 작업만 찾는다
            return Context(az=self._az(s), collector_healthy=self._collector_healthy(s),
                           jobs=self._cluster_jobs(s, node=s.node, alive=True))
        if s.signal == "job_failed":
            return self._job_failed(s)
        if s.signal == "stall":     # 작업 · 세대는 알람에 있다. 노드를 특정하지 않으므로 수집 경로는 클러스터 것만 본다
            return Context(az=UNKNOWN_AZ, collector_healthy=self._collector_healthy(s, node_path=False),
                           job_id=s.job_id, generation=s.generation)
        if s.signal == "straggler":     # 작업 · 세대 · 노드는 알람에 있다(trainer 지표 라벨)
            return Context(az=self._az(s), collector_healthy=self._collector_healthy(s), job_id=s.job_id,
                           generation=s.generation, gpu_uuid=self._gpu_uuid(s), step_seconds=self._step_seconds(s))
        job_id, generation = self._job(s)
        oom = code = node_oom = None
        # 종료 사유가 OOMKilled면 이미 메모리 부족이다(rules.py). 그 밖의 Pod 종료만 trainer 로그를 본다.
        # OOMKilled는 커널 로그에서 노드 전체 부족인지만 본다: 한도를 넘은 것이 아니면 거절하지 않는다
        if s.signal == "pod_exit" and s.reason != "OOMKilled" and job_id is not None and generation is not None:
            oom = self._trainer_line(s, job_id, generation, OOM_LINE)
            code = None if oom else self._code_error(s, job_id, generation)
        elif s.signal == "pod_exit" and job_id is not None and generation is not None:
            kernel = self._kernel_oom(s, job_id, generation)
            node_oom = kernel[:2] if kernel and kernel[2] else None
        return Context(
            az=self._az(s),
            collector_healthy=self._collector_healthy(s),
            job_id=job_id,
            generation=generation,
            gpu_uuid=self._gpu_uuid(s),
            log_line=(oom or code or node_oom or (None, None))[1],
            oom=oom is not None,
            node_oom=node_oom is not None,
            code_error=code is not None,
        )

    def _job_failed(self, s: Signal, at: datetime | None = None) -> Context:
        """작업 · 세대는 신호에 있다. 노드는 로그에서 찾고, 수집 경로는 클러스터 것만 본다.
        at = 「지금」 대신 쓸 시각. 알람은 실패 직후에 와서 지금 기준으로 묻지만, 재조회는 지난 일을 그때 기준으로 물어야 한다."""
        # 노드 전체 부족은 커널 로그로만 정한다: trainer 로그는 학습 코드가 찍는 줄이라 거절을 피하는 데 쓰일 수 있다
        cuda = self._trainer_line(s, s.job_id, s.generation, OOM_LINE)
        kernel = None if cuda else self._kernel_oom(s, s.job_id, s.generation, at)
        node_oom = kernel is not None and kernel[2]
        oom = cuda or (kernel[:2] if kernel else None)
        code = None if oom else self._code_error(s, s.job_id, s.generation, at)    # 메모리 부족이 먼저다(rules.py)
        # 원인 줄(메모리 부족 · 예외)을 찾았으면 그 줄과 그 Pod의 노드를 싣고, 실패 줄(결과)은 안 본다
        node, line = oom or code or self._trainer_line(s, s.job_id, s.generation, FAILED_LINE) or (None, None)
        if node is None and oom is None and code is None:   # 실패 줄은 노드를 찾으려고 보는 것이라 노드 라벨이 없으면 쓰지 않는다
            line = None
        evicted = None if oom or code else self._evicted(s, at)     # 앞의 것을 찾았으면 묻지 않는다
        if evicted:     # 원인은 쫓겨난 Pod다. 다른 랭크의 실패 줄(결과)이 아니라 그 Pod의 노드를 싣는다
            (node, kind), line = evicted, None
        rebalanced = None if oom or code or evicted else self._rebalanced(s, at)
        if rebalanced:  # 원인은 노드그룹이 비운 노드다. 쫓겨난 Pod와 같은 이유로 그 노드를 싣고 실패 줄은 뺀다
            node, line = (rebalanced[0] if len(rebalanced) == 1 else None), None
        return Context(az=self._az(s, at=s.ts, node=node) if node else UNKNOWN_AZ,
                       collector_healthy=self._collector_healthy(s, node_path=False, at=at),
                       job_id=s.job_id, generation=s.generation, node=node, log_line=line,
                       oom=oom is not None and not node_oom, node_oom=node_oom,
                       code_error=code is not None, evicted=kind if evicted else None, rebalanced=bool(rebalanced))

    def failed_execution(self, cluster: str, job_id: str, generation: int) -> tuple[Signal, Context] | None:
        """지난 실행(작업 · 세대)이 그 클러스터에서 실제로 실패했으면, 작업 실패 알람이 왔을 때와 같은 (신호, 보강 값).
        HOLD 증거 재조회용이다(docs/classifier.md 9절, GPU-365). 요청에 적힌 노드는 보지 않는다: 그 값이 틀려서 온 요청일 수 있다.
        None = 그 실행의 Pod가 그 클러스터에 없었거나, 실패한 흔적(trainer 종료 사유 · JobSet Failed)이 지표에 없다.
        여기의 조회가 실패하면 예외를 그대로 올린다: 「못 찾음」과 「못 물어봄」은 다른 답이다. 그 뒤 원인 조회는 알람 때처럼 모르는 값으로 둔다."""
        c, w = _q(cluster), RECHECK_LOOKBACK
        pods = (f'last_over_time(kube_pod_labels{{cluster="{c}", namespace="training",'
                f' label_devoops_job_id="{_q(job_id)}", label_devoops_generation="{generation}"}}[{w}])')
        if not self.query(f"count({pods})", None):
            return None
        # FailoverPodExit과 같은 근거(trainer가 Completed 아닌 사유로 끝난 시각) 가운데 가장 이른 것
        died = self.query(
            f'min(last_over_time(kube_pod_completion_time{{job="kube-state-metrics", cluster="{c}", namespace="training"}}[{w}])'
            f' and on (namespace, pod) (max_over_time(kube_pod_container_status_terminated_reason{{job="kube-state-metrics",'
            f' cluster="{c}", namespace="training", container="trainer", reason!="Completed"}}[{w}]) == 1)'
            f' and on (namespace, pod) {pods})', None)
        # FailoverJobFailed와 같은 근거(관리 클러스터 JobSet이 Failed가 된 시각). 죽은 Pod가 바로 지워져 위에 안 잡힌 경우
        failed = self.query(
            f'max(last_over_time(kube_customresource_jobset_failed_time{{job="kube-state-metrics", cluster="{MANAGER_CLUSTER}",'
            f' namespace="training", job_id="{_q(job_id)}", generation="{generation}"}}[{w}]))', None)
        times = [r["__value__"] for r in (*died, *failed) if r["__value__"] > 0]
        if not times:
            return None
        ts = datetime.fromtimestamp(min(times), timezone.utc)
        s = Signal(signal="job_failed", source="pod", alert=RECHECK_ALERT, cluster=cluster, ts=ts, job_id=job_id,
                   generation=generation, log_line=f"hold recheck: job-{job_id} generation {generation} failed")
        return s, self._job_failed(s, at=ts + LOG_AFTER)

    def site_now(self, cluster: str) -> tuple[Signal, Context, bool]:
        """VPN 상태 재확인용(docs/classifier.md 9.1절, GPU-220). (정상화 신호, 지금의 보강 값, 지표가 다시 들어오는가).
        들어옴 = 그 클러스터 Agent 지표가 최근 1분에 표본 3개 이상(정상화 알람과 같은 기준). 이 조회가 실패하면 예외(판단 못 함).
        보강 값 = 지금의 터널 · 인스턴스 값(못 읽은 값은 None)과, 들어올 때만 지금 그 클러스터에서 도는 작업."""
        now = self.clock()
        s = Signal(signal="site_recovered", source="site", alert=VPN_RECHECK_ALERT, cluster=cluster, ts=now)
        rows = self.query(f'min(count_over_time(up{{job="prometheus-agent", cluster="{_q(cluster)}"}}[1m]))', now)
        back = bool(rows) and rows[0]["__value__"] >= SITE_BACK_SAMPLES
        return s, Context(az=UNKNOWN_AZ, collector_healthy=True, jobs=self._cluster_jobs(s, alive=True) if back else None,
                          site=self._site_readings(s)), back

    def nodes_not_ready(self, cluster: str, job_id: str, generation: int) -> tuple[str, ...] | None:
        """그 작업 · 세대의 Pod가 최근 10분 안에 있던 노드 가운데 지금 Ready가 아닌(NotReady · Unknown · 삭제) 노드. 조회 실패는 None.
        종료 신호를 판정할 때 묻는다: 노드가 죽는 중이면 곧 노드 소실 사건이 온다(pipeline.py _pod_exit, GPU-220).
        KSM이 안 긁히면 노드 지표가 한꺼번에 사라져 전부 죽은 것처럼 보이므로, 그때는 빈 답을 낸다(FailoverGpuNodeLost와 같은 조건)."""
        c = _q(cluster)
        expr = (f'group by (node) (last_over_time(kube_pod_info{{cluster="{c}", namespace="training"}}[10m])'
                f' and on (namespace, pod) last_over_time(kube_pod_labels{{cluster="{c}", namespace="training",'
                f' label_devoops_job_id="{_q(job_id)}", label_devoops_generation="{generation}"}}[10m]))'
                f' unless on (node) (kube_node_status_condition{{cluster="{c}", condition="Ready", status="true"}} == 1)'
                f' and on () (max(up{{cluster="{c}", job="kube-state-metrics"}}) == 1)')
        try:
            rows = self.query(expr, None)
        except Exception as e:
            log("enrich.failed", what="nodes_not_ready", reason=str(e), cluster=cluster, job_id=job_id)
            return None
        return tuple(sorted(n for r in rows if (n := r.get("node"))))

    def _evicted(self, s: Signal, at: datetime | None = None) -> tuple[str | None, str] | None:
        """그 작업 · 세대의 Pod 가운데 최근 10분 안에 쫓겨난(Evicted) 것이 있으면 (그 노드, "pod" | "node"). 없거나 조회 실패면 None.
        쫓겨난 Pod는 곧 지워지고 종료 시각 지표가 없어 Pod 종료 알람이 못 본다(11/30 주입 ⑫) → 작업 실패를 판정할 때 지금 시각으로 묻는다.
        "node" = 그 노드가 같은 10분 안에 디스크 · 메모리 압박이었다(같은 노드에 다시 띄우면 또 쫓겨난다). 압박을 못 물어봤어도 "node".
        쫓겨난 Pod가 여러 노드에 있으면 노드는 비운다."""
        c = _q(s.cluster)
        rows = self._try("evicted", s,
                         f'group by (node) (last_over_time(kube_pod_info{{cluster="{c}", namespace="training"}}[10m])'
                         f' and on (namespace, pod) last_over_time(kube_pod_labels{{cluster="{c}", namespace="training",'
                         f' label_devoops_job_id="{_q(s.job_id)}", label_devoops_generation="{s.generation}"}}[10m])'
                         f' and on (namespace, pod) (max_over_time(kube_pod_status_reason{{cluster="{c}",'
                         f' namespace="training", reason="Evicted"}}[10m]) == 1))', at)
        nodes = sorted({n for r in rows or [] if (n := r.get("node"))})
        if not nodes:
            return None
        pressured = self._try("node_pressure", s,
                              f'group by (node) (max_over_time(kube_node_status_condition{{cluster="{c}",'
                              f' condition=~"DiskPressure|MemoryPressure", status="true"}}[10m]) == 1)', at)
        under = pressured is None or any(r.get("node") in nodes for r in pressured)
        return (nodes[0] if len(nodes) == 1 else None), ("node" if under else "pod")

    def _kernel_oom(self, s: Signal, job_id: str, generation: int,
                    at: datetime | None = None) -> tuple[str | None, str, bool] | None:
        """그 작업 · 세대의 Pod가 메모리 부족으로 커널에 죽었으면 (그 노드, 커널 로그 줄, 노드 전체 부족인가). 없거나 조회 실패면 None.
        한도를 넘은 줄(CONSTRAINT_MEMCG)을 먼저 찾고, 없을 때만 노드 전체 부족 줄(CONSTRAINT_NONE)을 찾는다: 둘 다 있으면 한도 초과다(거절).
        한도 줄 조회가 실패하면 노드 전체 줄도 안 본다(한도 초과가 아니라고 할 수 없다).
        죽은 Pod가 Pod 종료 알람보다 먼저 지워지면 종료 사유(OOMKilled)를 못 보고 trainer 로그에도 줄이 없다(12/01 주입 ⑥ 2회).
        노드와 시각만으로 찾지 않고 Pod UID로 고른다: 같은 노드의 다른 컨테이너가 죽은 것까지 이 작업 탓이 되면 재시도 없이 거절된다.
        Pod 안의 어느 컨테이너인지는 이 줄로 알 수 없다(사이드카가 한도를 넘어도 같은 판정)."""
        if self.logs is None:
            return None
        c = _q(s.cluster)
        rows = self._try("pod_uids", s,
                         f'group by (uid) (last_over_time(kube_pod_info{{cluster="{c}", namespace="training"}}[10m])'
                         f' and on (namespace, pod) last_over_time(kube_pod_labels{{cluster="{c}", namespace="training",'
                         f' label_devoops_job_id="{_q(job_id)}", label_devoops_generation="{generation}"}}[10m]))', at)
        uids = sorted({u.replace("-", "_") for r in rows or [] if POD_UID.fullmatch(u := r.get("uid", ""))})
        if not uids:
            return None
        for needle, node_wide in ((KERNEL_OOM_LINE, False), (KERNEL_NODE_OOM_LINE, True)):
            query = (f'{{k8s_cluster_name="{c}", service_name="kernel"}} |= "{needle}"'
                     f' |~ "pod({"|".join(uids)})"')
            try:
                found = self.logs(query, s.ts - LOG_BEFORE, s.ts + LOG_AFTER)
            except Exception as e:
                log("enrich.failed", what="kernel_oom", reason=str(e), cluster=s.cluster, job_id=job_id)
                return None
            if found is not None:
                return found[0].get("k8s_node_name") or None, found[1], node_wide
        return None

    def _rebalanced(self, s: Signal, at: datetime | None = None) -> list[str]:
        """그 작업 · 세대의 Pod가 최근 10분 안에 있던 노드 가운데, 재조정 권고를 받았고 cordon된 노드. 없거나 조회 실패면 빈 목록.
        관리형 노드그룹은 권고를 보고 대체 노드를 띄운 뒤 그 노드를 cordon하고 비운다. Pod는 노드가 NotReady가 되기 전에 죽어서
        노드 소실로 묶이지 못하고 Pod 장애로 나갔다(11/30 시험 기록 #12, GPU-219).
        권고만으로는 보지 않는다: 권고는 노드가 내려갈 때까지 남고(대체 노드를 못 띄우면 몇 시간), 그 사이의 프로그램 장애까지 노드 탓이 된다.
        cordon만으로도 보지 않는다: 사람 · 고장 격리도 cordon한다. 권고 지표는 출처를 고정한다(룰 FailoverSpotNotice와 같은 이유)."""
        c = _q(s.cluster)
        rows = self._try("rebalanced", s,
                         f'group by (node) (last_over_time(kube_pod_info{{cluster="{c}", namespace="training"}}[10m])'
                         f' and on (namespace, pod) last_over_time(kube_pod_labels{{cluster="{c}", namespace="training",'
                         f' label_devoops_job_id="{_q(s.job_id)}", label_devoops_generation="{s.generation}"}}[10m]))'
                         f' and on (node) last_over_time(spot_rebalance_recommendation_timestamp_seconds{{cluster="{c}",'
                         f' job="annotated-pods", namespace="monitoring", container="spot-notice-exporter"}}[10m])'
                         f' and on (node) (max_over_time(kube_node_spec_unschedulable{{cluster="{c}"}}[10m]) == 1)', at)
        return sorted({n for r in rows or [] if (n := r.get("node"))})

    def _try(self, what: str, s: Signal, expr: str, at: datetime | None) -> list[dict[str, Any]] | None:
        try:
            return self.query(expr, at)
        except Exception as e:
            log("enrich.failed", what=what, reason=str(e), cluster=s.cluster, node=s.node)
            return None

    def _code_error(self, s: Signal, job_id: str, generation: int,
                    at: datetime | None = None) -> tuple[str | None, str] | None:
        """그 작업 · 세대가 학습 코드 문제로 죽었으면 (그 노드, 예외 줄). 아니거나 확인하지 못하면 None (GPU-356).
        가장 먼저 찍힌 예외 줄 하나로 본다. 종류가 CODE_ERRORS면 그것만으로 코드 문제다.
        그 밖의 예외는 「첫 세대가 한 step도 못 갔을 때」만 코드 문제로 본다: 한 번도 진행한 적 없는 작업은 다시 띄워도 진행하지 못한다.
        학습 도중의 RuntimeError · ValueError는 같은 이름으로 통신 · 저장소 · GPU 오류도 나와서 가르지 않는다(지금처럼 재시작)."""
        found = self._trainer_line(s, job_id, generation, EXCEPTION_LINE, regex=True)
        if found is None:
            return None
        m = re.match(EXCEPTION_LINE, found[1])
        if m is None:
            return None
        kind = m.group(2).rsplit(".", 1)[-1]
        if kind in CODE_ERRORS:
            return found
        if generation != 1 or kind in NOT_CODE_ERRORS or any(w in found[1] for w in NOT_CODE_WORDS):
            return None
        sel = f'{{cluster="{_q(s.cluster)}", job_id="{_q(job_id)}", generation="{generation}"}}'
        rows = self._try("progress", s, f"max(max_over_time(train_current_step{sel}[15m]))", at)
        if rows is None or any(r["__value__"] >= 1 for r in rows):     # 조회 실패는 확인하지 못한 것이다
            return None
        return found

    def _trainer_line(self, s: Signal, job_id: str, generation: int, needle: str,
                      regex: bool = False) -> tuple[str | None, str] | None:
        """그 작업 · 세대의 모든 trainer Pod 로그에서 needle이 든(regex면 needle 식에 맞는), 가장 먼저 찍힌 줄의 (노드, 줄). 못 찾으면 None.
        Pod 하나가 아니라 작업 전체를 본다: Pod 종료 사건은 랭크마다 나가는데 판정이 랭크마다 갈리면 안 된다."""
        if self.logs is None:
            return None
        pods = _q(re.escape(f"job-{job_id}-g{generation:04d}-")) + ".+"
        query = (f'{{k8s_cluster_name="{_q(s.cluster)}", k8s_namespace_name="training", k8s_container_name="trainer",'
                 f' k8s_pod_name=~"{pods}"}} ' + (f"|~ `{needle}`" if regex else f'|= "{needle}"'))
        try:
            found = self.logs(query, s.ts - LOG_BEFORE, s.ts + LOG_AFTER)
        except Exception as e:
            log("enrich.failed", what="trainer_line", needle=needle, reason=str(e), cluster=s.cluster, job_id=job_id)
            return None
        if found is None:
            return None
        return found[0].get("k8s_node_name") or None, found[1]

    def _collector_healthy(self, s: Signal, node_path: bool = True, at: datetime | None = None) -> bool:
        """분류 시점(지금, at을 주면 그 시각) 기준. node_path=False면 그 노드의 Fluent Bit은 보지 않는다(노드가 사라진 신호)."""
        c = _q(s.cluster)
        expr = f'up{{cluster="{c}", job=~"prometheus-agent|otel-gateway"}}'
        if node_path:
            expr += f' or up{{cluster="{c}", job="fluent-bit", node="{_q(s.node)}"}}'
        rows = self._try("collector", s, expr, at)
        if rows is None:
            return False
        jobs = COLLECTOR_JOBS if node_path else COLLECTOR_JOBS[:2]
        up = {job: [r["__value__"] for r in rows if r.get("job") == job] for job in jobs}
        return all(values and min(values) == 1 for values in up.values())

    def _job(self, s: Signal) -> tuple[str | None, int | None]:
        """신호 발생 시각에 그 Pod(또는 그 노드의 Pod)에 붙어 있던 작업 라벨. Pod가 이미 사라졌어도 5분 안이면 찾는다."""
        c = _q(s.cluster)
        labels = f'last_over_time(kube_pod_labels{{cluster="{c}", label_devoops_job_id!=""%s}}[5m])'
        if s.pod:
            expr = labels % f', pod="{_q(s.pod)}"'
        else:
            expr = (labels % "") + (f' and on (namespace, pod)'
                                    f' last_over_time(kube_pod_info{{cluster="{c}", node="{_q(s.node)}"}}[5m])')
        rows = self._try("job", s, expr, s.ts)
        jobs = {r["label_devoops_job_id"] for r in rows or []}
        if len(jobs) != 1:          # 없거나, 한 노드에 여러 작업 → 특정할 수 없다
            return None, None
        generations = [int(g) for r in rows if (g := r.get("label_devoops_generation", "")).isdigit()]
        return jobs.pop(), max(generations) if generations else None

    def _cluster_jobs(self, s: Signal, node: str | None = None,
                      alive: bool = False) -> tuple[tuple[str, int | None], ...] | None:
        """신호 시각(마지막 샘플)에 그 클러스터(node를 주면 그 노드)에서 Running이던 학습 Pod의 (작업, 가장 큰 세대). 끝난 Pod는 뺀다.
        alive = 대상이 아직 살아 있는 신호(스팟 예고). 직전 5분이 아니라 그 시각의 값만 본다: 5분 창은 방금 끝난 작업의
        Pod까지 잡아, 같은 노드에 새 작업이 떠 있으면 작업이 둘로 보인다(12/07 실제 회수 — 4분 전 정지된 작업이 같이 잡혀
        job_id 없는 사건이 나갔고 예고 2분을 못 썼다, GPU-219). 사라진 뒤에 오는 신호(노드 소실 · 사이트)는 창이 있어야 찾는다."""
        c = _q(s.cluster)

        def last(selector: str) -> str:
            return selector if alive else f"last_over_time({selector}[5m])"

        on_node = ('' if node is None else
                   f' and on (namespace, pod) {last(f'kube_pod_info{{cluster="{c}", node="{_q(node)}"}}')}')
        rows = self._try("cluster_jobs", s,
                         last(f'kube_pod_labels{{cluster="{c}", label_devoops_job_id!=""}}')
                         + ' and on (namespace, pod)'
                         + f' ({last(f'kube_pod_status_phase{{cluster="{c}", phase="Running"}}')} == 1)'
                         + on_node, s.ts)
        if rows is None:
            return None
        if not rows and not self._ksm_was_up(s):    # KSM이 먼저 죽어 있었으면 「작업 없음」이 아니라 「모름」
            return None
        generations: dict[str, list[int]] = {}
        for r in rows:
            g = r.get("label_devoops_generation", "")
            generations.setdefault(r["label_devoops_job_id"], []).extend([int(g)] if g.isdigit() else [])
        return tuple((job, max(gens) if gens else None) for job, gens in sorted(generations.items()))

    def _site_readings(self, s: Signal) -> dict[str, Any]:
        """지금 AWS API로 본 터널 · 그 클러스터의 인스턴스 값(site-evidence-exporter). 못 읽은 값은 None.
        aws_observed_at = 두 조회(vpn · instances) 중 더 오래 전에 성공한 쪽의 시각. 하나라도 없으면 None.
        원인은 여기서 정하지 않는다(rules.py site_evidence)."""
        now = self.clock()
        rows = self._try("site_evidence", s, f'{{__name__=~"site_evidence_.+", job="{SITE_EVIDENCE_JOB}"}}', now) or []

        def value(name: str, **labels: str) -> float | None:
            found = [r["__value__"] for r in rows
                     if r.get("__name__") == name and all(r.get(k) == v for k, v in labels.items())]
            return found[0] if len(found) == 1 else None

        def count(name: str, **labels: str) -> int | None:
            v = value(name, **labels)
            return None if v is None else int(v)

        at = [value("site_evidence_last_success_timestamp_seconds", api=api) for api in ("vpn", "instances")]
        return {"observed_at": now,
                "vpn_tunnels_up": count("site_evidence_vpn_tunnels_up"),
                "vpn_tunnels_total": count("site_evidence_vpn_tunnels_total"),
                "instances_running": count("site_evidence_instances_running", eks_cluster=s.cluster),
                "instances_impaired": count("site_evidence_instances_impaired", eks_cluster=s.cluster),
                "aws_observed_at": None if None in at else min(at)}

    def _ksm_was_up(self, s: Signal) -> bool:
        """신호 시각(직전 5분)에 그 클러스터 KSM이 긁히고 있었나. 조회 실패 · 지표 없음 · 0이면 False."""
        rows = self._try("ksm_up", s, f'last_over_time(up{{cluster="{_q(s.cluster)}", job="kube-state-metrics"}}[5m])', s.ts)
        return bool(rows) and all(r["__value__"] == 1 for r in rows)

    def _az(self, s: Signal, at: datetime | None = None, node: str | None = None) -> str:
        """at을 주면 그 시각 직전 5분의 마지막 값(노드가 이미 지워졌을 수 있는 신호). node는 신호에 노드가 없을 때."""
        # TODO(EKS overlay): KSM --metric-labels-allowlist에 nodes=[topology.kubernetes.io/zone]을 넣어야 값이 나온다
        expr = f'kube_node_labels{{cluster="{_q(s.cluster)}", node="{_q(node or s.node)}"}}'
        rows = self._try("az", s, expr if at is None else f'last_over_time({expr}[5m])', at)
        zones = {z for r in rows or [] if (z := r.get("label_topology_kubernetes_io_zone"))}
        return zones.pop() if len(zones) == 1 else UNKNOWN_AZ

    def _step_seconds(self, s: Signal) -> tuple[float, float] | None:
        """그 작업 · 세대의 평균 step 시간 (지금 = 느린 값, 느려지기 직전 = 정상 값). FSDP는 랭크가 같이 나아가
        step 시간이 랭크마다 같으므로 작업 전체로 본다. 시작부터 느렸으면 직전 값이 없어 None.
        느린 값은 느려진 뒤 구간만(STEP_SLOW_MIN ~ MAX), 정상 값은 느려지기 직전 5분으로 잰다."""
        sel = f'{{cluster="{_q(s.cluster)}", job_id="{_q(s.job_id)}", generation="{s.generation}", phase="steady"}}'
        slow = int(min(max(self.clock() - s.ts, STEP_SLOW_MIN), STEP_SLOW_MAX).total_seconds())
        found = []
        for what, window, at in (("step_slow", f"{slow}s", None), ("step_normal", "5m", s.ts - STEP_NORMAL_BEFORE)):
            expr = f'sum(rate(train_step_seconds_sum{sel}[{window}])) / sum(rate(train_step_seconds_count{sel}[{window}]))'
            rows = self._try(what, s, expr, at)
            value = rows[0]["__value__"] if rows else None
            if value is None or not value > 0 or value == float("inf"):     # NaN(그 창에 step이 없음)도 여기서 걸린다
                return None
            found.append(value)
        return found[0], found[1]

    def _gpu_uuid(self, s: Signal) -> str | None:
        if s.signal not in ("xid", "straggler") or s.gpu_uuid:
            return None
        rows = self._try("gpu_uuid", s,
                         f'last_over_time({GPU_METRIC}{{cluster="{_q(s.cluster)}", node="{_q(s.node)}"}}[5m])', s.ts)
        uuids = {u for r in rows or [] if (u := r.get("UUID"))}
        return uuids.pop() if len(uuids) == 1 else None
