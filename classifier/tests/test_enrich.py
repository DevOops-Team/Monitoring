from datetime import datetime, timedelta, timezone

import pytest

from classifier.enrich import Enricher, _earliest, _q
from classifier.signals import Signal

TS = datetime(2026, 11, 18, 14, 2, 11, tzinfo=timezone.utc)
GPU = "GPU-b850f46d-d5ea-c752-ddf3-c4453e44d3f7"
UP = [{"job": "prometheus-agent", "__value__": 1.0}, {"job": "otel-gateway", "__value__": 1.0},
      {"job": "fluent-bit", "node": "n1", "__value__": 1.0}]
POD = {"namespace": "training", "pod": "job-3f9a1c2e-g0003-w-0-0",
       "label_devoops_job_id": "3f9a1c2e", "label_devoops_generation": "3", "__value__": 1.0}


def signal(**kw) -> Signal:
    base = dict(signal="xid", source="dmesg", alert="GpuXid", cluster="eks-a", ts=TS, node="n1", xid=79)
    return Signal(**{**base, **kw})


class FakeMimir:
    """식에 들어 있는 지표 이름으로 답을 고른다. 받은 (식, 시각)을 기록한다."""
    def __init__(self, **answers):
        self.answers, self.calls = answers, []

    def __call__(self, expr, at=None):
        self.calls.append((expr, at))
        for name, rows in self.answers.items():
            if name in expr:
                if isinstance(rows, Exception):
                    raise rows
                return rows
        return []


def test_all_found():
    mimir = FakeMimir(kube_pod_labels=[POD], DCGM_FI_DEV_GPU_TEMP=[{"UUID": GPU, "__value__": 41.0}],
                      kube_node_labels=[{"label_topology_kubernetes_io_zone": "us-east-2a", "__value__": 1.0}], up=UP)
    ctx = Enricher(mimir)(signal())
    assert (ctx.job_id, ctx.generation, ctx.gpu_uuid, ctx.az, ctx.collector_healthy) == (
        "3f9a1c2e", 3, GPU, "us-east-2a", True)
    at = {expr.split("{")[0].split("(")[-1]: t for expr, t in mimir.calls}
    assert at["kube_pod_labels"] == TS and at["DCGM_FI_DEV_GPU_TEMP"] == TS     # 신호 발생 시각 기준
    assert at["up"] is None                                                     # 수집 경로는 지금 기준


def test_nothing_found_is_unknown():
    ctx = Enricher(FakeMimir())(signal())
    assert (ctx.job_id, ctx.generation, ctx.gpu_uuid, ctx.az, ctx.collector_healthy) == (
        None, None, None, "unknown", False)


def test_query_failure_is_unknown():
    err = TimeoutError("timed out")
    ctx = Enricher(FakeMimir(kube_pod_labels=err, DCGM_FI_DEV_GPU_TEMP=err, kube_node_labels=err, up=err))(signal())
    assert (ctx.job_id, ctx.collector_healthy, ctx.az) == (None, False, "unknown")


def test_collector_needs_all_three_up():
    assert not Enricher(FakeMimir(up=UP[:2]))(signal()).collector_healthy               # fluent-bit 없음
    down = [UP[0], UP[1], {**UP[2], "__value__": 0.0}]
    assert not Enricher(FakeMimir(up=down))(signal()).collector_healthy


def test_two_jobs_on_node_is_unresolved():
    other = {**POD, "pod": "job-aaaa1111-g0001-w-0-0", "label_devoops_job_id": "aaaa1111"}
    ctx = Enricher(FakeMimir(kube_pod_labels=[POD, other]))(signal())
    assert (ctx.job_id, ctx.generation) == (None, None)


def test_same_job_two_generations_takes_latest():
    old = {**POD, "pod": "job-3f9a1c2e-g0002-w-0-0", "label_devoops_generation": "2"}
    assert Enricher(FakeMimir(kube_pod_labels=[old, POD]))(signal()).generation == 3


def test_pod_exit_looks_up_by_pod():
    mimir = FakeMimir(kube_pod_labels=[POD])
    ctx = Enricher(mimir)(signal(signal="pod_exit", source="pod", xid=None, exit_code=137, pod=POD["pod"]))
    assert ctx.job_id == "3f9a1c2e"
    job_expr = next(e for e, _ in mimir.calls if "kube_pod_labels" in e)
    assert f'pod="{POD["pod"]}"' in job_expr and "kube_pod_info" not in job_expr
    assert not any("DCGM" in e for e, _ in mimir.calls)         # Xid 신호가 아니면 GPU를 찾지 않는다


def test_gpu_uuid_in_label_skips_lookup():
    mimir = FakeMimir()
    Enricher(mimir)(signal(gpu_uuid=GPU))
    assert not any("DCGM" in e for e, _ in mimir.calls)


def site():
    return signal(signal="site", source="site", xid=None, node=None)


def test_site_finds_running_jobs_of_the_cluster():
    """끊기기 전 마지막 시각(신호 시각)에 Running이던 학습 Pod를 작업별로 묶고, 세대는 가장 큰 값."""
    rows = [POD, {**POD, "pod": "job-3f9a1c2e-g0002-w-0-0", "label_devoops_generation": "2"},
            {**POD, "pod": "job-7c1d0b2a-g0001-w-0-0", "label_devoops_job_id": "7c1d0b2a", "label_devoops_generation": ""}]
    mimir = FakeMimir(kube_pod_labels=rows, up=UP)
    ctx = Enricher(mimir)(site())
    assert (ctx.jobs, ctx.job_id, ctx.collector_healthy, ctx.az) == (
        (("3f9a1c2e", 3), ("7c1d0b2a", None)), None, False, "unknown")
    (expr, at), = mimir.calls
    assert at == TS and 'cluster="eks-a"' in expr and 'phase="Running"' in expr


def test_site_lookup_failure_is_none():
    ctx = Enricher(FakeMimir(kube_pod_labels=RuntimeError("down")))(site())
    assert ctx.jobs is None


def test_site_no_jobs_only_if_ksm_was_up():
    """작업 0개는 그 시각에 KSM이 긁히고 있었을 때만 「작업 없음」. KSM이 먼저 죽었으면 「모름」(None → HOLD 1건)."""
    up = {"job": "kube-state-metrics", "__value__": 1.0}
    mimir = FakeMimir(**{"kube-state-metrics": [up]})
    assert Enricher(mimir)(site()).jobs == ()
    assert mimir.calls[-1][1] == TS and 'cluster="eks-a"' in mimir.calls[-1][0]
    assert Enricher(FakeMimir(**{"kube-state-metrics": [{**up, "__value__": 0.0}]}))(site()).jobs is None
    assert Enricher(FakeMimir())(site()).jobs is None                                       # 지표 자체가 없음
    assert Enricher(FakeMimir(**{"kube-state-metrics": RuntimeError("down")}))(site()).jobs is None


def test_label_values_are_escaped():
    assert _q('n1"} or up{x="') == 'n1\\"} or up{x=\\"'
    mimir = FakeMimir()
    Enricher(mimir)(signal(node='n1"} or vector(1) #'))
    assert all('node="n1\\"} or vector(1) #"' in e for e, _ in mimir.calls if "node=" in e)


def node_lost():
    return signal(signal="node_lost", source="node", xid=None)


def test_node_lost_finds_the_running_job_on_that_node():
    """신호 시각(마지막 Ready)에 그 노드에서 Running이던 학습 Pod. 그 노드의 Fluent Bit이 꺼진 것은 당연해서 수집 경로에서 뺀다."""
    zone = [{"label_topology_kubernetes_io_zone": "us-east-2a", "__value__": 1.0}]
    mimir = FakeMimir(kube_pod_labels=[POD], kube_node_labels=zone, up=UP[:2])
    ctx = Enricher(mimir)(node_lost())
    assert (ctx.jobs, ctx.job_id, ctx.collector_healthy, ctx.az) == ((("3f9a1c2e", 3),), None, True, "us-east-2a")
    jobs_expr, jobs_at = next((e, t) for e, t in mimir.calls if "kube_pod_labels" in e)
    assert jobs_at == TS and 'phase="Running"' in jobs_expr and 'kube_pod_info{cluster="eks-a", node="n1"}' in jobs_expr
    assert jobs_expr.count("last_over_time(") == 3      # 노드가 이미 사라졌다: 직전 5분의 마지막 값으로 찾는다
    up_expr = next(e for e, _ in mimir.calls if e.startswith("up{"))
    assert "fluent-bit" not in up_expr
    az_expr, az_at = next((e, t) for e, t in mimir.calls if "kube_node_labels" in e)
    assert az_at == TS and az_expr.startswith("last_over_time(")      # 노드가 이미 지워졌을 수 있다


def test_spot_finds_the_running_job_on_that_node():
    """예고 시각에 그 노드에서 Running이던 학습 Pod를 노드 소실과 같은 식으로 찾는다. 작업이 없으면 빈 목록(KSM이 긁힐 때만)."""
    spot = signal(signal="spot", source="spot", xid=None)
    mimir = FakeMimir(kube_pod_labels=[POD], up=UP)
    ctx = Enricher(mimir)(spot)
    assert (ctx.jobs, ctx.job_id) == ((("3f9a1c2e", 3),), None)
    jobs_expr = next(e for e, _ in mimir.calls if "kube_pod_labels" in e)
    assert 'phase="Running"' in jobs_expr and 'kube_pod_info{cluster="eks-a", node="n1"}' in jobs_expr
    assert "last_over_time" not in jobs_expr       # 노드가 살아 있다: 방금 끝난 작업의 Pod(직전 5분)를 같이 세지 않는다
    up = {"__value__": 1.0}
    assert Enricher(FakeMimir(**{"kube-state-metrics": [up]}))(spot).jobs == ()
    assert Enricher(FakeMimir(kube_pod_labels=RuntimeError("down")))(spot).jobs is None


def test_node_lost_still_needs_cluster_collectors():
    assert not Enricher(FakeMimir(up=UP[:1]))(node_lost()).collector_healthy             # 게이트웨이 없음


def test_node_lost_no_jobs_only_if_ksm_was_up():
    up = {"job": "kube-state-metrics", "__value__": 1.0}
    assert Enricher(FakeMimir(**{"kube-state-metrics": [up]}))(node_lost()).jobs == ()
    assert Enricher(FakeMimir())(node_lost()).jobs is None
    assert Enricher(FakeMimir(kube_pod_labels=RuntimeError("down")))(node_lost()).jobs is None


def test_job_failed_takes_job_from_the_alert_and_checks_cluster_collectors_only():
    """작업 실패 신호는 노드가 없다. 작업 · 세대는 알람 값 그대로, 수집 경로는 클러스터 것만 본다."""
    s = signal(signal="job_failed", source="pod", node=None, xid=None, job_id="3f9a1c2e", generation=3)
    mimir = FakeMimir(up=UP[:2])
    ctx = Enricher(mimir)(s)
    assert (ctx.job_id, ctx.generation, ctx.collector_healthy, ctx.az) == ("3f9a1c2e", 3, True, "unknown")
    # 작업을 찾는 조회(label_devoops_job_id!="")는 없다. 쫓겨난 Pod 조회는 알람의 작업 값으로 묻는다
    assert all("fluent-bit" not in e and 'label_devoops_job_id!=""' not in e for e, _ in mimir.calls)
    assert Enricher(FakeMimir(up=UP[:1]))(s).collector_healthy is False


def test_stall_takes_job_from_the_alert_and_checks_cluster_collectors_only():
    """학습 멈춤 신호도 노드가 없다. 작업 · 세대는 알람 값 그대로, 수집 경로는 클러스터 것만 본다."""
    s = signal(signal="stall", source="pod", node=None, xid=None, job_id="3f9a1c2e", generation=3)
    mimir = FakeMimir(up=UP[:2])
    ctx = Enricher(mimir)(s)
    assert (ctx.job_id, ctx.generation, ctx.collector_healthy, ctx.az) == ("3f9a1c2e", 3, True, "unknown")
    assert all("fluent-bit" not in e for e, _ in mimir.calls)
    assert Enricher(FakeMimir(up=UP[:1]))(s).collector_healthy is False


# ---------- 작업 실패: 죽은 Pod의 노드를 trainer 로그에서 찾는다 (GPU-288) ----------
FAILED_LINE = "E1125 08:00:07.199000 1 api.py:869] failed (exitcode: -9) local_rank: 0 (pid: 61) of binary: /opt/conda/bin/python3.11"
JOB_FAILED = dict(signal="job_failed", source="pod", node=None, xid=None, job_id="3f9a1c2e", generation=3)


OOM_LINE = "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 2.00 GiB. GPU 0 has a total capacity of 14.57 GiB"


class FakeLogs:
    """answer = 실패 줄 조회의 답, oom = 메모리 부족 줄 조회의 답, kernel = 커널 로그 조회의 답, exc = 예외 줄 조회의 답."""
    def __init__(self, answer, oom=None, kernel=None, exc=None, node_oom=None):
        self.answer, self.oom, self.kernel, self.exc, self.calls = answer, oom, kernel, exc, []
        self.node_oom = node_oom

    def __call__(self, query, start, end):
        self.calls.append((query, start, end))
        answer = (self.oom if "CUDA out of memory" in query else
                  self.node_oom if "CONSTRAINT_NONE" in query else
                  self.kernel if 'service_name="kernel"' in query else
                  self.exc if "|~ `" in query else self.answer)
        if isinstance(answer, Exception):
            raise answer
        return answer


def test_job_failed_fills_node_and_log_line_from_the_trainer_log():
    logs = FakeLogs(({"k8s_node_name": "n7", "k8s_pod_name": "job-3f9a1c2e-g0003-workers-0-1-ck529"}, FAILED_LINE))
    mimir = FakeMimir(up=UP[:2], kube_node_labels=[{"label_topology_kubernetes_io_zone": "us-east-2b", "__value__": 1.0}])
    ctx = Enricher(mimir, logs)(signal(**JOB_FAILED))
    assert (ctx.node, ctx.log_line, ctx.az, ctx.collector_healthy, ctx.oom) == ("n7", FAILED_LINE, "us-east-2b", True, False)
    query, start, end = logs.calls[-1]      # 메모리 부족 줄을 먼저 찾고, 없으면 실패 줄
    assert 'k8s_cluster_name="eks-a"' in query and r'k8s_pod_name=~"job\\-3f9a1c2e\\-g0003\\-.+"' in query
    assert '|= "failed (exitcode"' in query and start < TS < end
    assert any('node="n7"' in e for e, _ in mimir.calls)        # 영역은 찾은 노드로 본다


@pytest.mark.parametrize("answer", [None, TimeoutError("timed out"), ({"k8s_pod_name": "p"}, FAILED_LINE)])
def test_job_failed_without_a_usable_log_line_stays_without_node(answer):
    """줄이 없음 · 조회 실패 · 노드 라벨 없음 → 지금처럼 노드 없이 낸다."""
    ctx = Enricher(FakeMimir(up=UP[:2]), FakeLogs(answer))(signal(**JOB_FAILED))
    assert (ctx.node, ctx.log_line, ctx.az, ctx.job_id, ctx.collector_healthy) == (None, None, "unknown", "3f9a1c2e", True)


def test_job_failed_without_loki_does_not_look():
    assert Enricher(FakeMimir(up=UP[:2]))(signal(**JOB_FAILED)).node is None


def test_job_id_cannot_break_the_log_query():
    logs = FakeLogs(None)
    Enricher(FakeMimir(), logs)(signal(**{**JOB_FAILED, "job_id": 'a.b"c'}))
    assert r'k8s_pod_name=~"job\\-a\\.b\"c\\-g0003\\-.+"}' in logs.calls[0][0]     # 정규식 문자 앞에 \\, 따옴표는 \"


def test_earliest_line_across_pods_wins():
    """전 랭크가 같이 죽으면 Pod마다 줄이 있다. 가장 먼저 찍힌 줄의 Pod를 고른다."""
    body = {"status": "success", "data": {"result": [
        {"stream": {"k8s_node_name": "n2"}, "values": [["1795585474457673425", "late"]]},
        {"stream": {"k8s_node_name": "n1"}, "values": [["1795585474220018244", "first"], ["1795585474900000000", "x"]]},
    ]}}
    assert _earliest(body) == ({"k8s_node_name": "n1"}, "first")
    assert _earliest({"status": "success", "data": {"result": []}}) is None


# ---------- 메모리 부족: trainer 로그에 CUDA out of memory가 있으면 oom (GPU-222) ----------
POD_EXIT = dict(signal="pod_exit", source="pod", xid=None, pod=POD["pod"], reason="Error")


def test_pod_exit_with_cuda_oom_in_any_pod_of_the_job():
    """랭크 1이 메모리 부족으로 죽고 랭크 0은 따라 죽었다. 랭크 0의 사건도 같은 판정이 되게 작업 전체 로그를 본다."""
    logs = FakeLogs(None, oom=({"k8s_node_name": "n7", "k8s_pod_name": "job-3f9a1c2e-g0003-w-0-1"}, OOM_LINE))
    ctx = Enricher(FakeMimir(kube_pod_labels=[POD], up=UP), logs)(signal(**POD_EXIT))
    assert (ctx.oom, ctx.log_line, ctx.job_id, ctx.generation, ctx.node) == (True, OOM_LINE, "3f9a1c2e", 3, None)
    (query, start, end), = logs.calls
    assert r'k8s_pod_name=~"job\\-3f9a1c2e\\-g0003\\-.+"' in query and '|= "CUDA out of memory"' in query and start < TS < end


@pytest.mark.parametrize("oom", [None, TimeoutError("timed out")])
def test_pod_exit_without_oom_line_is_not_oom(oom):
    ctx = Enricher(FakeMimir(kube_pod_labels=[POD], up=UP), FakeLogs(None, oom=oom))(signal(**POD_EXIT))
    assert (ctx.oom, ctx.log_line, ctx.job_id) == (False, None, "3f9a1c2e")


@pytest.mark.parametrize("kw, mimir", [
    ({"reason": "OOMKilled"}, {"kube_pod_labels": [POD]}),      # 종료 사유로 이미 안다
    ({}, {}),                                                   # 어느 작업인지 모른다
    ({"signal": "xid", "source": "dcgm", "xid": 79, "pod": None, "reason": None}, {"kube_pod_labels": [POD]}),
])
def test_log_is_not_searched_when_it_cannot_change_the_verdict(kw, mimir):
    logs = FakeLogs(None, oom=({"k8s_node_name": "n7"}, OOM_LINE))
    ctx = Enricher(FakeMimir(up=UP, **mimir), logs)(signal(**{**POD_EXIT, **kw}))
    assert (ctx.oom, logs.calls) == (False, [])


def test_job_failed_with_cuda_oom_takes_node_and_line_from_the_oom_line():
    logs = FakeLogs(({"k8s_node_name": "n3"}, FAILED_LINE), oom=({"k8s_node_name": "n7"}, OOM_LINE))
    ctx = Enricher(FakeMimir(up=UP[:2]), logs)(signal(**JOB_FAILED))
    assert (ctx.oom, ctx.node, ctx.log_line) == (True, "n7", OOM_LINE)
    assert len(logs.calls) == 1         # 찾았으면 실패 줄은 안 본다


def test_job_failed_oom_line_without_node_label_is_still_oom():
    ctx = Enricher(FakeMimir(up=UP[:2]), FakeLogs(None, oom=({}, OOM_LINE)))(signal(**JOB_FAILED))
    assert (ctx.oom, ctx.node, ctx.log_line) == (True, None, OOM_LINE)


# ---------- 메모리 부족: 죽은 Pod가 지워져 사유를 못 봤으면 커널 로그에서 찾는다 (GPU-222, 12/01 주입 ⑥ 2회) ----------
KERNEL_LINE = ("oom-kill:constraint=CONSTRAINT_MEMCG,nodemask=(null),cpuset=cri-containerd-a3ee.scope,mems_allowed=0,"
               "oom_memcg=/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod6dfe8f6f_e560_4c2c_b501_199a04788bf6.slice/"
               "cri-containerd-a3ee.scope,task=python3.11,pid=84511,uid=1000")
UIDS = {"by (uid)": [{"uid": "6dfe8f6f-e560-4c2c-b501-199a04788bf6", "__value__": 1.0},
                     {"uid": "a64d9d59-e1c0-450a-8352-676c7d01b292", "__value__": 1.0}]}


def test_job_failed_with_a_kernel_oom_line_of_its_pod_is_oom():
    logs = FakeLogs(({"k8s_node_name": "n3"}, FAILED_LINE), kernel=({"k8s_node_name": "n7"}, KERNEL_LINE))
    mimir = FakeMimir(**UIDS, kube_pod_status_reason=EVICTED, up=UP[:2])
    ctx = Enricher(mimir, logs)(signal(**JOB_FAILED))
    assert (ctx.oom, ctx.node, ctx.log_line, ctx.evicted) == (True, "n7", KERNEL_LINE, None)
    expr, at = mimir.calls[0]
    assert at is None and "[10m]" in expr and "kube_pod_info" in expr
    assert 'label_devoops_job_id="3f9a1c2e"' in expr and 'label_devoops_generation="3"' in expr
    (_, _, _), (query, start, end) = logs.calls      # GPU 메모리 부족 줄 → 커널 줄. 찾았으면 실패 줄은 안 본다
    assert query == ('{k8s_cluster_name="eks-a", service_name="kernel"} |= "oom-kill:constraint=CONSTRAINT_MEMCG"'
                     ' |~ "pod(6dfe8f6f_e560_4c2c_b501_199a04788bf6|a64d9d59_e1c0_450a_8352_676c7d01b292)"')
    assert start < TS < end
    assert all("kube_pod_status_reason" not in e for e, _ in mimir.calls)       # 메모리 부족이 먼저다


@pytest.mark.parametrize("uids, kernel", [
    (UIDS, None),                                   # 그 Pod의 줄이 없다(같은 노드의 다른 컨테이너가 죽은 줄은 UID가 달라 안 걸린다)
    (UIDS, TimeoutError("timed out")),              # Loki 조회 실패
    ({"by (uid)": TimeoutError("timed out")}, ({"k8s_node_name": "n7"}, KERNEL_LINE)),      # Pod UID를 못 구함
    ({"by (uid)": [{"uid": 'x"} |= "', "__value__": 1.0}]}, ({"k8s_node_name": "n7"}, KERNEL_LINE)),    # UID 모양이 아님
    ({}, ({"k8s_node_name": "n7"}, KERNEL_LINE)),   # Pod가 지표에 없음
])
def test_job_failed_without_a_kernel_oom_line_stays_as_before(uids, kernel):
    logs = FakeLogs(({"k8s_node_name": "n3"}, FAILED_LINE), kernel=kernel)
    ctx = Enricher(FakeMimir(**uids), logs)(signal(**JOB_FAILED))
    assert (ctx.oom, ctx.node, ctx.log_line) == (False, "n3", FAILED_LINE)


def test_kernel_log_is_not_searched_when_cuda_oom_was_found_or_for_pod_exit():
    logs = FakeLogs(None, oom=({"k8s_node_name": "n3"}, OOM_LINE), kernel=({"k8s_node_name": "n7"}, KERNEL_LINE))
    mimir = FakeMimir(**UIDS)
    assert Enricher(mimir, logs)(signal(**JOB_FAILED)).log_line == OOM_LINE
    assert all("by (uid)" not in e for e, _ in mimir.calls)
    logs = FakeLogs(None, kernel=({"k8s_node_name": "n7"}, KERNEL_LINE))    # 사유가 OOMKilled가 아닌 Pod 종료는 커널 로그를 안 본다
    assert Enricher(FakeMimir(**UIDS, kube_pod_labels=[POD], up=UP), logs)(signal(**POD_EXIT)).oom is False


# ---------- 노드 전체 메모리 부족: 그 Pod가 죽었어도 한도를 넘은 것이 아니다 → 거절하지 않는다 (GPU-222, 12/14) ----------
# TODO(EKS 주입): 커널 형식을 보고 쓴 표본이다. 실제 줄로 바꾼다
NODE_OOM_LINE = ("oom-kill:constraint=CONSTRAINT_NONE,nodemask=(null),cpuset=cri-containerd-a3ee.scope,mems_allowed=0,global_oom,"
                 "task_memcg=/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod6dfe8f6f_e560_4c2c_b501_199a04788bf6.slice/"
                 "cri-containerd-a3ee.scope,task=python3.11,pid=84511,uid=1000")
OOM_KILLED = {**POD_EXIT, "reason": "OOMKilled"}


def test_oomkilled_pod_exit_with_a_node_wide_kernel_line_is_node_oom():
    logs = FakeLogs(None, node_oom=({"k8s_node_name": "n7"}, NODE_OOM_LINE))
    ctx = Enricher(FakeMimir(**UIDS, kube_pod_labels=[POD], up=UP), logs)(signal(**OOM_KILLED))
    assert (ctx.node_oom, ctx.oom, ctx.log_line, ctx.job_id) == (True, False, NODE_OOM_LINE, "3f9a1c2e")


@pytest.mark.parametrize("kernel, node_oom", [
    (None, None),
    (({"k8s_node_name": "n7"}, KERNEL_LINE), ({"k8s_node_name": "n7"}, NODE_OOM_LINE)),     # 둘 다 있으면 한도 초과다
    (TimeoutError("timed out"), ({"k8s_node_name": "n7"}, NODE_OOM_LINE)),      # 한도 줄을 못 물어봤으면 노드 전체 줄도 안 믿는다
    (None, TimeoutError("timed out")),
])
def test_oomkilled_pod_exit_without_a_node_wide_line_stays_as_before(kernel, node_oom):
    logs = FakeLogs(None, kernel=kernel, node_oom=node_oom)
    ctx = Enricher(FakeMimir(**UIDS, kube_pod_labels=[POD], up=UP), logs)(signal(**OOM_KILLED))
    assert (ctx.node_oom, ctx.oom, ctx.log_line) == (False, False, None)     # 판정은 종료 사유로 한다(rules.py → refuse)


def test_job_failed_with_a_node_wide_kernel_line_is_node_oom_not_oom():
    logs = FakeLogs(({"k8s_node_name": "n3"}, FAILED_LINE), node_oom=({"k8s_node_name": "n7"}, NODE_OOM_LINE))
    mimir = FakeMimir(**UIDS, kube_pod_status_reason=EVICTED, up=UP[:2])
    ctx = Enricher(mimir, logs)(signal(**JOB_FAILED))
    assert (ctx.node_oom, ctx.oom, ctx.node, ctx.log_line, ctx.evicted) == (True, False, "n7", NODE_OOM_LINE, None)


def straggler():
    return signal(signal="straggler", source="straggler", alert="FailoverStraggler", xid=None,
                  job_id="3f9a1c2e", generation=3, ratio=1.6)


class StepMimir(FakeMimir):
    """step 시간만 조회 시각에 따라 답이 다르다: 지금(None) = 느린 값, 과거 = 정상 값."""
    def __init__(self, slow, normal, **answers):
        super().__init__(**answers)
        self.slow, self.normal = slow, normal

    def __call__(self, expr, at=None):
        if "train_step_seconds" in expr:
            self.calls.append((expr, at))
            return self.slow if at is None else self.normal
        return super().__call__(expr, at)


def test_straggler_takes_job_from_the_alert_and_reads_both_step_times():
    mimir = StepMimir([{"__value__": 1.6}], [{"__value__": 1.0}], up=UP,
                      DCGM_FI_DEV_GPU_TEMP=[{"UUID": GPU, "__value__": 41.0}])
    ctx = Enricher(mimir, clock=lambda: TS + timedelta(seconds=195))(straggler())     # 느려진 지 3분 15초
    assert (ctx.job_id, ctx.generation, ctx.gpu_uuid, ctx.collector_healthy) == ("3f9a1c2e", 3, GPU, True)
    assert ctx.step_seconds == (1.6, 1.0)
    steps = [(expr, at) for expr, at in mimir.calls if "train_step_seconds" in expr]
    assert [at for _, at in steps] == [None, TS - timedelta(minutes=1)]     # 지금, 느려지기 1분 전
    assert "[195s]" in steps[0][0] and "[5m]" not in steps[0][0]            # 느린 값은 느려진 뒤 구간만 본다
    assert "[5m]" in steps[1][0]                                            # 정상 값은 직전 5분
    assert all('job_id="3f9a1c2e", generation="3", phase="steady"' in expr for expr, _ in steps)
    assert not any("kube_pod_labels" in expr for expr, _ in mimir.calls)    # 작업을 찾으러 가지 않는다


@pytest.mark.parametrize("elapsed, window", [(10, "[60s]"), (195, "[195s]"), (900, "[300s]")])
def test_straggler_slow_window_follows_how_long_it_has_been_slow(elapsed, window):
    mimir = StepMimir([{"__value__": 1.6}], [{"__value__": 1.0}], up=UP)
    Enricher(mimir, clock=lambda: TS + timedelta(seconds=elapsed))(straggler())
    assert window in next(expr for expr, at in mimir.calls if "train_step_seconds" in expr and at is None)


@pytest.mark.parametrize("slow, normal", [
    ([{"__value__": 1.6}], []),                         # 시작부터 느렸다: 직전 값이 없음
    ([{"__value__": 1.6}], [{"__value__": float("nan")}]),
    ([], [{"__value__": 1.0}]),
    (RuntimeError("timeout"), [{"__value__": 1.0}]),
])
def test_straggler_without_both_step_times_is_none(slow, normal):
    class Mimir(StepMimir):
        def __call__(self, expr, at=None):
            rows = super().__call__(expr, at)
            if isinstance(rows, Exception):
                raise rows
            return rows
    assert Enricher(Mimir(slow, normal, up=UP))(straggler()).step_seconds is None


def test_nodes_not_ready_lists_the_jobs_nodes_that_are_not_ready():
    """종료 신호를 판정할 때 묻는다(GPU-220). 지금 시각으로, 그 작업 · 세대의 노드만, KSM이 긁힐 때만."""
    mimir = FakeMimir(kube_node_status_condition=[{"node": "n2", "__value__": 1.0}, {"node": "n1", "__value__": 1.0}])
    assert Enricher(mimir).nodes_not_ready("eks-a", "3f9a1c2e", 3) == ("n1", "n2")
    (expr, at), = mimir.calls
    assert at is None and 'label_devoops_job_id="3f9a1c2e", label_devoops_generation="3"' in expr
    assert 'unless on (node) (kube_node_status_condition{cluster="eks-a", condition="Ready", status="true"} == 1)' in expr
    assert 'up{cluster="eks-a", job="kube-state-metrics"}' in expr


def test_nodes_not_ready_is_empty_when_all_ready_and_none_when_the_query_fails():
    assert Enricher(FakeMimir()).nodes_not_ready("eks-a", "3f9a1c2e", 3) == ()
    assert Enricher(FakeMimir(kube_node_status_condition=RuntimeError("down"))).nodes_not_ready("eks-a", "3f9a1c2e", 3) is None


# ---------- 작업 실패: 쫓겨난(Evicted) Pod를 Mimir에서 찾는다 (GPU-191) ----------
# 쫓겨난 Pod는 로그에 원인 줄이 없고(11/30 주입 ⑫) 종료 시각 지표도 없어 Pod 종료 알람이 못 본다
EVICTED = [{"node": "n7", "__value__": 1.0}]
PRESSURE = [{"node": "n7", "__value__": 1.0}]


def test_job_failed_with_an_evicted_pod_takes_its_node():
    mimir = FakeMimir(kube_pod_status_reason=EVICTED, kube_node_status_condition=[], up=UP[:2],
                      kube_node_labels=[{"label_topology_kubernetes_io_zone": "us-east-2b", "__value__": 1.0}])
    ctx = Enricher(mimir, FakeLogs(None))(signal(**JOB_FAILED))
    assert (ctx.evicted, ctx.node, ctx.log_line, ctx.az, ctx.oom) == ("pod", "n7", None, "us-east-2b", False)
    expr, at = next((e, t) for e, t in mimir.calls if "kube_pod_status_reason" in e)
    assert at is None and 'reason="Evicted"' in expr and "[10m]" in expr      # 지금 시각에서 최근 10분(Pod는 곧 지워진다)
    assert 'label_devoops_job_id="3f9a1c2e"' in expr and 'label_devoops_generation="3"' in expr


def test_evicted_from_a_node_under_pressure_is_marked_node():
    mimir = FakeMimir(kube_pod_status_reason=EVICTED, kube_node_status_condition=PRESSURE, up=UP[:2])
    assert Enricher(mimir)(signal(**JOB_FAILED)).evicted == "node"
    expr = next(e for e, _ in mimir.calls if "kube_node_status_condition" in e)
    assert "DiskPressure|MemoryPressure" in expr and 'status="true"' in expr


def test_pressure_on_another_node_does_not_count():
    mimir = FakeMimir(kube_pod_status_reason=EVICTED, kube_node_status_condition=[{"node": "n9", "__value__": 1.0}])
    assert Enricher(mimir)(signal(**JOB_FAILED)).evicted == "pod"


def test_unknown_pressure_is_treated_as_node():
    """압박 조회가 실패하면 같은 노드에 다시 띄워도 되는지 모른다 → 사람이 보게(hold) 노드 문제로 둔다."""
    mimir = FakeMimir(kube_pod_status_reason=EVICTED, kube_node_status_condition=TimeoutError("timed out"))
    ctx = Enricher(mimir)(signal(**JOB_FAILED))
    assert (ctx.evicted, ctx.node) == ("node", "n7")


@pytest.mark.parametrize("answer", [[], TimeoutError("timed out")])
def test_no_evicted_pod_or_failed_lookup_changes_nothing(answer):
    logs = FakeLogs(({"k8s_node_name": "n3"}, FAILED_LINE))
    ctx = Enricher(FakeMimir(kube_pod_status_reason=answer, up=UP[:2]), logs)(signal(**JOB_FAILED))
    assert (ctx.evicted, ctx.node, ctx.log_line) == (None, "n3", FAILED_LINE)


def test_evicted_pods_on_two_nodes_leave_the_node_empty():
    mimir = FakeMimir(kube_pod_status_reason=EVICTED + [{"node": "n8", "__value__": 1.0}], kube_node_status_condition=[])
    ctx = Enricher(mimir)(signal(**JOB_FAILED))
    assert (ctx.evicted, ctx.node) == ("pod", None)


# ---------- 작업 실패: 재조정 권고로 노드그룹이 비운 노드 (GPU-219) ----------
# 관리형 노드그룹은 재조정 권고를 보고 대체 노드를 띄운 뒤 그 노드를 cordon하고 비운다. Pod는 노드가 NotReady가 되기 전에 죽는다(11/30 시험 기록 #12)
REBALANCED = [{"node": "n5", "__value__": 1.0}]


def test_job_failed_on_a_node_being_rebalanced_takes_that_node():
    logs = FakeLogs(({"k8s_node_name": "n3"}, FAILED_LINE))      # 다른 랭크의 실패 줄(결과)
    mimir = FakeMimir(spot_rebalance_recommendation=REBALANCED, up=UP[:2])
    ctx = Enricher(mimir, logs)(signal(**JOB_FAILED))
    assert (ctx.rebalanced, ctx.node, ctx.log_line, ctx.evicted, ctx.oom) == (True, "n5", None, None, False)
    expr, at = next((e, t) for e, t in mimir.calls if "spot_rebalance_recommendation" in e)
    assert at is None and "[10m]" in expr       # 지금 시각에서 최근 10분(노드는 곧 지워진다)
    assert 'label_devoops_job_id="3f9a1c2e"' in expr and 'label_devoops_generation="3"' in expr
    # 권고만으로는 안 된다(권고는 몇 시간 남는다). 노드그룹이 비우기 시작한 것(cordon)까지 본다
    assert "kube_node_spec_unschedulable" in expr and "== 1" in expr
    assert 'container="spot-notice-exporter"' in expr and 'namespace="monitoring"' in expr      # 출처 고정


@pytest.mark.parametrize("answer", [[], TimeoutError("timed out")])
def test_no_rebalanced_node_or_failed_lookup_changes_nothing(answer):
    logs = FakeLogs(({"k8s_node_name": "n3"}, FAILED_LINE))
    ctx = Enricher(FakeMimir(spot_rebalance_recommendation=answer, up=UP[:2]), logs)(signal(**JOB_FAILED))
    assert (ctx.rebalanced, ctx.node, ctx.log_line) == (False, "n3", FAILED_LINE)


def test_rebalanced_nodes_on_two_nodes_leave_the_node_empty():
    mimir = FakeMimir(spot_rebalance_recommendation=REBALANCED + [{"node": "n6", "__value__": 1.0}])
    ctx = Enricher(mimir)(signal(**JOB_FAILED))
    assert (ctx.rebalanced, ctx.node) == (True, None)


def test_oom_and_evicted_win_over_rebalanced_and_skip_the_lookup():
    mimir = FakeMimir(spot_rebalance_recommendation=REBALANCED, up=UP[:2])
    ctx = Enricher(mimir, FakeLogs(None, oom=({"k8s_node_name": "n3"}, OOM_LINE)))(signal(**JOB_FAILED))
    assert (ctx.oom, ctx.rebalanced, ctx.node) == (True, False, "n3")
    mimir = FakeMimir(kube_pod_status_reason=EVICTED, spot_rebalance_recommendation=REBALANCED, kube_node_status_condition=[])
    ctx = Enricher(mimir)(signal(**JOB_FAILED))
    assert (ctx.evicted, ctx.rebalanced, ctx.node) == ("pod", False, "n7")
    assert all("spot_rebalance_recommendation" not in e for e, _ in mimir.calls)


def test_oom_wins_over_evicted_and_skips_the_lookup():
    mimir = FakeMimir(kube_pod_status_reason=EVICTED, up=UP[:2])
    ctx = Enricher(mimir, FakeLogs(None, oom=({"k8s_node_name": "n3"}, OOM_LINE)))(signal(**JOB_FAILED))
    assert (ctx.oom, ctx.evicted, ctx.node) == (True, None, "n3")
    assert all("kube_pod_status_reason" not in e for e, _ in mimir.calls)


# ---------- 학습 코드 오류: trainer 로그의 예외 줄로 가른다 (GPU-356) ----------
# 12/04 작업 09c20382가 step 0에서 죽을 때 남긴 줄(원문)
COMPILER_LINE = "[rank0]: RuntimeError: Failed to find C compiler. Please specify via CC environment variable."
FIRST_RUN = {**JOB_FAILED, "generation": 1}
STEPS = "train_current_step"


def exc(line, node="n7"):
    return FakeLogs(({"k8s_node_name": "n3"}, FAILED_LINE), exc=({"k8s_node_name": node}, line))


@pytest.mark.parametrize("line", [
    "ModuleNotFoundError: No module named 'my_utils'",
    "[rank1]: TypeError: forward() got an unexpected keyword argument 'labels'",
    'SyntaxError: invalid syntax',
    "[rank0]: transformers.utils.MyKeyError: 'text'",      # 모듈 경로가 붙어도 마지막 이름으로 본다
])
def test_an_exception_that_is_always_a_code_error_is_one_whatever_the_progress(line):
    """예외 종류만으로 코드 문제다. 세대 3 · 학습 도중이어도, 진행을 묻지 않고 refuse."""
    line = line.replace("MyKeyError", "KeyError")
    mimir, logs = FakeMimir(up=UP[:2], **{STEPS: [{"__value__": 5000.0}]}), exc(line)
    ctx = Enricher(mimir, logs)(signal(**JOB_FAILED))
    assert (ctx.code_error, ctx.node, ctx.log_line, ctx.oom) == (True, "n7", line, False)
    assert all(STEPS not in e for e, _ in mimir.calls)
    query, start, end = logs.calls[-1]      # 메모리 부족 줄 → 예외 줄. 찾았으면 실패 줄은 안 본다
    assert r'k8s_pod_name=~"job\\-3f9a1c2e\\-g0003\\-.+"' in query and "|~ `^(" in query and start < TS < end


def test_first_run_that_never_made_a_step_and_died_of_any_exception_is_a_code_error():
    mimir = FakeMimir(up=UP[:2])        # 진행 지표가 없다 = 한 step도 못 갔다
    ctx = Enricher(mimir, exc(COMPILER_LINE))(signal(**FIRST_RUN))
    assert (ctx.code_error, ctx.node, ctx.log_line) == (True, "n7", COMPILER_LINE)
    expr, at = next((e, at) for e, at in mimir.calls if STEPS in e)
    assert at is None and 'job_id="3f9a1c2e"' in expr and 'generation="1"' in expr and 'cluster="eks-a"' in expr


@pytest.mark.parametrize("generation, steps", [
    (1, [{"__value__": 367.0}]),            # 첫 세대지만 학습 도중이다
    (1, TimeoutError("timed out")),         # 진행을 못 물어봤다
    (3, []),                                # 다시 띄운 세대다
])
def test_other_exceptions_are_not_code_errors_unless_the_first_run_made_no_step(generation, steps):
    """RuntimeError는 같은 이름으로 통신 · 저장소 · GPU 오류도 나온다 → 지금처럼(실패 줄의 노드, 재시작)."""
    ctx = Enricher(FakeMimir(up=UP[:2], **{STEPS: steps}), exc(COMPILER_LINE))(signal(**{**JOB_FAILED, "generation": generation}))
    assert (ctx.code_error, ctx.node, ctx.log_line) == (False, "n3", FAILED_LINE)


@pytest.mark.parametrize("line", [
    "torch.distributed.elastic.multiprocessing.errors.ChildFailedError:",          # 다른 랭크가 죽은 결과
    "[rank0]: torch.distributed.DistBackendError: NCCL error in: ../torch/csrc/distributed/c10d/NCCLUtils.hpp:317",
    "[rank1]: RuntimeError: NCCL communicator was aborted on rank 1.",
    "RuntimeError: CUDA error: unspecified launch failure",
    "TimeoutError: The client socket has timed out after 900000ms while trying to connect to (10.0.0.1, 29500).",
    "ConnectionResetError: [Errno 104] Connection reset by peer",
    "    raise RuntimeError('boom')",       # 트레이스백 안의 raise 줄은 예외 줄이 아니다(Loki가 잘못 줘도 안 쓴다)
])
def test_communication_and_gpu_side_exceptions_are_never_code_errors(line):
    """첫 세대가 한 step도 못 갔어도, 다시 띄우면 풀릴 수 있는 것은 재시작한다."""
    ctx = Enricher(FakeMimir(up=UP[:2]), exc(line))(signal(**FIRST_RUN))
    assert (ctx.code_error, ctx.log_line) == (False, FAILED_LINE)


@pytest.mark.parametrize("answer", [None, TimeoutError("timed out")])
def test_no_exception_line_or_failed_lookup_changes_nothing(answer):
    logs = FakeLogs(({"k8s_node_name": "n3"}, FAILED_LINE), exc=answer)
    ctx = Enricher(FakeMimir(up=UP[:2]), logs)(signal(**FIRST_RUN))
    assert (ctx.code_error, ctx.node, ctx.log_line) == (False, "n3", FAILED_LINE)


def test_pod_exit_with_an_exception_line_in_any_pod_of_the_job():
    """랭크마다 Pod 종료 사건이 온다. 판정이 랭크마다 갈리지 않게 작업 전체 로그를 본다."""
    line = "[rank1]: AttributeError: 'NoneType' object has no attribute 'shape'"
    logs = FakeLogs(None, exc=({"k8s_node_name": "n7"}, line))
    ctx = Enricher(FakeMimir(kube_pod_labels=[POD], up=UP), logs)(signal(**POD_EXIT))
    assert (ctx.code_error, ctx.oom, ctx.log_line, ctx.job_id, ctx.generation) == (True, False, line, "3f9a1c2e", 3)
    assert len(logs.calls) == 2         # 메모리 부족 줄 → 예외 줄


def test_oom_wins_over_code_error_and_code_error_over_evicted():
    """메모리 부족도 예외 줄(torch.OutOfMemoryError)을 남긴다. 먼저 찾은 것이 판정이고 뒤의 것은 묻지 않는다."""
    logs = FakeLogs(None, oom=({"k8s_node_name": "n3"}, OOM_LINE), exc=({"k8s_node_name": "n7"}, "TypeError: x"))
    ctx = Enricher(FakeMimir(up=UP[:2]), logs)(signal(**JOB_FAILED))
    assert (ctx.oom, ctx.code_error, ctx.log_line, len(logs.calls)) == (True, False, OOM_LINE, 1)
    mimir = FakeMimir(kube_pod_status_reason=EVICTED, spot_rebalance_recommendation=REBALANCED, up=UP[:2])
    ctx = Enricher(mimir, exc("TypeError: x"))(signal(**JOB_FAILED))
    assert (ctx.code_error, ctx.evicted, ctx.rebalanced, ctx.node) == (True, None, False, "n7")
    assert all("kube_pod_status_reason" not in e and "spot_rebalance" not in e for e, _ in mimir.calls)


# ---------- HOLD 증거 재조회: 지난 실행의 실패를 다시 찾는다 (GPU-365) ----------
FAILED_AT = TS - timedelta(hours=3)
PLACED = [{"__value__": 2.0}]


def recheck_mimir(**answers):
    """앞에 둔 이름이 먼저 맞는다. 종료 시각 · JobSet 실패 시각 식에도 kube_pod_labels가 들어 있어 순서가 필요하다."""
    return FakeMimir(**{"kube_pod_completion_time": [], "kube_customresource_jobset_failed_time": [],
                        "kube_pod_status_reason": [], "spot_rebalance": [], "kube_pod_info": [], **answers})


def test_failed_execution_is_found_from_the_jobset_failed_time():
    mimir = recheck_mimir(kube_customresource_jobset_failed_time=[{"__value__": FAILED_AT.timestamp()}],
                          kube_pod_labels=PLACED, up=UP[:2])
    logs = FakeLogs(({"k8s_node_name": "n7"}, FAILED_LINE))
    s, ctx = Enricher(mimir, logs).failed_execution("eks-a", "3f9a1c2e", 3)
    assert (s.signal, s.source, s.cluster, s.job_id, s.generation, s.ts, s.node) == (
        "job_failed", "pod", "eks-a", "3f9a1c2e", 3, FAILED_AT, None)
    assert (ctx.job_id, ctx.generation, ctx.node, ctx.log_line, ctx.collector_healthy) == (
        "3f9a1c2e", 3, "n7", FAILED_LINE, True)
    _, start, end = logs.calls[-1]
    assert start < FAILED_AT < end                      # 로그는 지금이 아니라 실패 시각 둘레에서 찾는다
    jobset = next(e for e, _ in mimir.calls if "jobset_failed_time" in e)
    assert 'cluster="onprem-manager"' in jobset and 'job_id="3f9a1c2e", generation="3"' in jobset


def test_failed_execution_asks_the_cause_queries_at_the_failure_time_not_now():
    mimir = recheck_mimir(kube_customresource_jobset_failed_time=[{"__value__": FAILED_AT.timestamp()}],
                          kube_pod_labels=PLACED, up=UP[:2])
    Enricher(mimir, FakeLogs(None)).failed_execution("eks-a", "3f9a1c2e", 3)
    at = {name: t for e, t in mimir.calls for name in ("up{", "Evicted", "spot_rebalance", "group by (uid)") if name in e}
    assert at == {name: FAILED_AT + timedelta(minutes=1) for name in ("up{", "Evicted", "spot_rebalance", "group by (uid)")}
    # 같은 조회가 알람 경로에서는 지금 기준 그대로다
    alert = recheck_mimir(up=UP[:2])
    Enricher(alert, FakeLogs(None))(signal(**JOB_FAILED))
    assert {t for e, t in alert.calls if "up{" in e or "Evicted" in e or "group by (uid)" in e} == {None}


def test_failed_execution_takes_the_earliest_of_pod_death_and_jobset_failure():
    died = FAILED_AT - timedelta(seconds=20)
    mimir = recheck_mimir(kube_pod_completion_time=[{"__value__": died.timestamp()}],
                          kube_customresource_jobset_failed_time=[{"__value__": FAILED_AT.timestamp()}],
                          kube_pod_labels=PLACED)
    s, _ = Enricher(mimir).failed_execution("eks-a", "3f9a1c2e", 3)
    assert s.ts == died
    pods = next(e for e, _ in mimir.calls if "kube_pod_completion_time" in e)
    assert 'container="trainer", reason!="Completed"' in pods and 'label_devoops_generation="3"' in pods


def test_execution_that_was_never_in_that_cluster_is_not_found():
    mimir = recheck_mimir(kube_customresource_jobset_failed_time=[{"__value__": FAILED_AT.timestamp()}])
    assert Enricher(mimir).failed_execution("eks-b", "3f9a1c2e", 3) is None
    assert len(mimir.calls) == 1 and 'cluster="eks-b"' in mimir.calls[0][0]     # 배치부터 본다. 없으면 더 묻지 않는다


def test_execution_without_any_failure_trace_is_not_found():
    assert Enricher(recheck_mimir(kube_pod_labels=PLACED)).failed_execution("eks-a", "3f9a1c2e", 3) is None


@pytest.mark.parametrize("failing", ["kube_pod_labels", "kube_pod_completion_time", "kube_customresource_jobset_failed_time"])
def test_failed_execution_lookup_failure_is_raised_not_swallowed(failing):
    """「못 찾음」과 「못 물어봄」은 다른 답이다(no_evidence / lookup_failed)."""
    answers = {"kube_customresource_jobset_failed_time": [{"__value__": FAILED_AT.timestamp()}],
               "kube_pod_labels": PLACED, failing: TimeoutError("timed out")}
    with pytest.raises(TimeoutError):
        Enricher(recheck_mimir(**answers)).failed_execution("eks-a", "3f9a1c2e", 3)


# --- 사이트 신호의 근거 읽기 (GPU-220) ---

def evidence_rows(up=0.0, at=TS.timestamp() - 20):
    name = lambda n, **labels: {"__name__": f"site_evidence_{n}", "job": "site-evidence-exporter", **labels}
    return [{**name("vpn_tunnels_up"), "__value__": up}, {**name("vpn_tunnels_total"), "__value__": 2.0},
            {**name("instances_running", eks_cluster="eks-a"), "__value__": 5.0},
            {**name("instances_impaired", eks_cluster="eks-a"), "__value__": 1.0},
            {**name("instances_running", eks_cluster="eks-b"), "__value__": 9.0},
            {**name("last_success_timestamp_seconds", api="vpn"), "__value__": at},
            {**name("last_success_timestamp_seconds", api="instances"), "__value__": at + 5}]


def test_site_readings_are_off_by_default():
    mimir = FakeMimir(site_evidence_=evidence_rows())
    assert Enricher(mimir)(site()).site is None
    assert not any("site_evidence_" in expr for expr, _ in mimir.calls)


def test_site_readings_of_that_cluster_now():
    mimir = FakeMimir(site_evidence_=evidence_rows())
    r = Enricher(mimir, clock=lambda: TS, site_evidence=True)(site()).site
    assert r == {"observed_at": TS, "vpn_tunnels_up": 0, "vpn_tunnels_total": 2, "instances_running": 5,
                 "instances_impaired": 1, "aws_observed_at": TS.timestamp() - 20}     # 두 조회 중 더 오래된 쪽
    expr, at = next(c for c in mimir.calls if "site_evidence_" in c[0])
    assert 'job="site-evidence-exporter"' in expr and at == TS      # 출처를 고정하고 지금 값을 읽는다


def test_site_readings_missing_or_failed_are_none():
    empty = {"observed_at": TS, "vpn_tunnels_up": None, "vpn_tunnels_total": None, "instances_running": None,
             "instances_impaired": None, "aws_observed_at": None}
    for mimir in (FakeMimir(), FakeMimir(site_evidence_=RuntimeError("down"))):
        assert Enricher(mimir, clock=lambda: TS, site_evidence=True)(site()).site == empty
    rows = [r for r in evidence_rows() if r.get("eks_cluster") != "eks-a" and r.get("api") != "vpn"]
    r = Enricher(FakeMimir(site_evidence_=rows), clock=lambda: TS, site_evidence=True)(site()).site
    assert (r["instances_running"], r["aws_observed_at"]) == (None, None)     # 다른 클러스터 값을 쓰지 않는다


def test_site_recovered_reads_jobs_running_now():
    mimir = FakeMimir(kube_pod_labels=[POD], site_evidence_=evidence_rows(up=2.0))
    s = signal(signal="site_recovered", source="site", xid=None, node=None)
    ctx = Enricher(mimir, clock=lambda: TS, site_evidence=True)(s)
    assert (ctx.jobs, ctx.collector_healthy, ctx.site["vpn_tunnels_up"]) == ((("3f9a1c2e", 3),), True, 2)
    expr = next(e for e, _ in mimir.calls if "kube_pod_labels" in e)
    assert "last_over_time" not in expr        # 지금 도는 것만. 끊기기 전의 Pod를 5분 창으로 끌어오지 않는다


def test_site_now_reads_agent_samples_jobs_and_readings():
    mimir = FakeMimir(count_over_time=[{"__value__": 4.0}], kube_pod_labels=[POD], site_evidence_=evidence_rows(up=2.0))
    s, ctx, back = Enricher(mimir, clock=lambda: TS, site_evidence=True).site_now("eks-a")
    assert back and (s.signal, s.source, s.cluster, s.ts) == ("site_recovered", "site", "eks-a", TS)
    assert (ctx.jobs, ctx.collector_healthy, ctx.site["vpn_tunnels_up"]) == ((("3f9a1c2e", 3),), True, 2)
    expr = mimir.calls[0][0]
    assert 'job="prometheus-agent"' in expr and 'cluster="eks-a"' in expr and "[1m]" in expr


@pytest.mark.parametrize("samples", [[{"__value__": 2.0}], []])
def test_site_now_not_arriving(samples):
    mimir = FakeMimir(count_over_time=samples, kube_pod_labels=[POD], site_evidence_=evidence_rows(up=2.0))
    _, ctx, back = Enricher(mimir, clock=lambda: TS, site_evidence=True).site_now("eks-a")
    assert not back and ctx.jobs is None and ctx.site["vpn_tunnels_up"] == 2


def test_site_now_agent_query_failure_raises():
    with pytest.raises(RuntimeError):
        Enricher(FakeMimir(count_over_time=RuntimeError("mimir down")), clock=lambda: TS).site_now("eks-a")


def test_job_failed_with_both_kernel_lines_is_container_oom():
    logs = FakeLogs(None, kernel=({"k8s_node_name": "n7"}, KERNEL_LINE), node_oom=({"k8s_node_name": "n7"}, NODE_OOM_LINE))
    ctx = Enricher(FakeMimir(**UIDS, up=UP[:2]), logs)(signal(**JOB_FAILED))
    assert (ctx.oom, ctx.node_oom, ctx.log_line) == (True, False, KERNEL_LINE)


def test_node_wide_text_in_the_trainer_log_does_not_escape_refuse():
    # trainer 로그는 학습 코드가 찍는다. 거기에 커널 줄 모양을 섞어 찍어도 노드 전체 부족으로 보지 않는다
    forged = OOM_LINE + " oom-kill:constraint=CONSTRAINT_NONE,global_oom"
    ctx = Enricher(FakeMimir(**UIDS, up=UP[:2]), FakeLogs(None, oom=({"k8s_node_name": "n3"}, forged)))(signal(**JOB_FAILED))
    assert (ctx.oom, ctx.node_oom) == (True, False)
