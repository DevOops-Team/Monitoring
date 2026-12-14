"""schemas/examples의 장면을 신호로 넣으면 같은 판정이 나오는지 본다."""
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from classifier.publish import validate
from classifier.rules import Rules
from classifier.signals import Signal

EXAMPLES = Path(__file__).resolve().parents[2] / "schemas" / "examples"
SIGNAL_OF = {"dmesg": "xid", "dcgm": "xid", "pod": "pod_exit", "spot": "spot", "site": "site", "node": "node_lost"}
TS = datetime(2026, 11, 18, 14, 2, 11, tzinfo=timezone.utc)

rules = Rules.load()


def signal(**kw) -> Signal:
    base = dict(signal="xid", source="dmesg", alert="GpuXid", cluster="eks-a", ts=TS, node="n1")
    return Signal(**{**base, **kw})


# 07 · 09(스트래글러)는 증거 계산이 따로라 아래 test_straggler_examples에서 본다
@pytest.mark.parametrize("name", [
    "01-hw-xid79-isolate", "02-hw-xid48-reset", "03-app-xid13-restart", "04-hwwarn-xid63-none",
    "05-infra-spot-evacuate", "06-site-az-fence", "08-hold-collector-down", "10-infra-node-lost-isolate",
])
def test_examples(name):
    ex = json.loads((EXAMPLES / f"{name}.json").read_text(encoding="utf-8"))
    s = signal(signal=SIGNAL_OF[ex["source"]], source=ex["source"], node=ex["node"],
               xid=ex["raw"]["xid"], exit_code=ex["raw"]["exit_code"])
    v = rules.judge(s, ex["collector_healthy"])
    assert (v.category, v.action, v.confidence) == (ex["category"], ex["suggested_action"], ex["confidence"])


@pytest.mark.parametrize("xid", [45, 174])
def test_loop_xids_ignored(xid):
    # 컨트롤러 조치(Pod 종료)가 만드는 Xid라 사건을 내면 루프가 된다
    assert rules.judge(signal(xid=xid), True) is None


def test_exit_code_0_ignored():
    assert rules.judge(signal(signal="pod_exit", source="pod", exit_code=0, pod="p"), True) is None


def test_exit_code_75_is_failure():
    # ADR-43: 75(옛 STOP)는 더 이상 뜻이 없다. 펜싱 종료는 job.lifecycle로 거르고, 75는 일반 Pod 종료로 본다
    v = rules.judge(signal(signal="pod_exit", source="pod", reason="Error", exit_code=75, pod="p"), True)
    assert (v.category, v.action) == ("app", "restart_in_place")


def test_completed_ignored():
    assert rules.judge(signal(signal="pod_exit", source="pod", reason="Completed", pod="p"), True) is None


@pytest.mark.parametrize("kw", [{"reason": "Error"}, {"reason": "Error", "exit_code": 137}])
def test_pod_exit(kw):
    v = rules.judge(signal(signal="pod_exit", source="pod", pod="p", **kw), True)
    assert (v.category, v.action) == ("app", "restart_in_place")


def test_example_11_oom_refuse():
    # 종료 사유는 알람 라벨이라 사건에는 raw.log_line 문구로만 남는다 → 위 test_examples와 따로 본다
    ex = json.loads((EXAMPLES / "11-app-oom-refuse.json").read_text(encoding="utf-8"))
    validate(ex)
    v = rules.judge(signal(signal="pod_exit", source=ex["source"], node=ex["node"], pod="p", reason="OOMKilled"), True)
    assert (v.category, v.action, v.confidence) == (ex["category"], ex["suggested_action"], ex["confidence"])


def test_container_oom_is_refused():
    # 메모리 한도는 제출본 값이라 다시 띄워도 같은 자리에서 죽는다 → 재시도 없이 실패 확정(GPU-222)
    v = rules.judge(signal(signal="pod_exit", source="pod", pod="p", reason="OOMKilled"), True)
    assert (v.category, v.action, v.confidence) == ("app", "refuse", 0.9)


@pytest.mark.parametrize("kw", [dict(signal="pod_exit", pod="p", reason="Error"),
                                dict(signal="job_failed", node=None, job_id="3f9a1c2e", generation=3)])
def test_oom_found_outside_the_signal_is_refused(kw):
    v = rules.judge(signal(source="pod", **kw), True, oom=True)
    assert (v.category, v.action) == ("app", "refuse")


def test_oom_does_not_touch_other_signals():
    assert rules.judge(signal(xid=79), True, oom=True).action == "isolate_migrate"


@pytest.mark.parametrize("kw", [dict(signal="pod_exit", pod="p", reason="Error"),
                                dict(signal="job_failed", node=None, job_id="3f9a1c2e", generation=1)])
def test_code_error_is_refused(kw):
    """다시 띄워도 같은 줄에서 죽는다 → 재시도 없이 실패 (GPU-356)."""
    v = rules.judge(signal(source="pod", **kw), True, code_error=True)
    assert (v.category, v.action, v.confidence) == ("app", "refuse", 0.8)


def test_code_error_does_not_touch_other_signals_and_is_hold_when_the_collector_is_down():
    assert rules.judge(signal(xid=79), True, code_error=True).action == "isolate_migrate"
    v = rules.judge(signal(signal="pod_exit", source="pod", pod="p", reason="Error"), False, code_error=True)
    assert (v.category, v.action) == ("app", "hold")


def test_oom_with_collector_down_is_hold():
    v = rules.judge(signal(signal="pod_exit", source="pod", pod="p", reason="OOMKilled"), False)
    assert (v.category, v.action) == ("app", "hold")


def test_job_failed_is_judged_like_pod_exit():
    v = rules.judge(signal(signal="job_failed", source="pod", node=None, job_id="3f9a1c2e", generation=3), True)
    assert (v.category, v.action, v.confidence, v.matched) == ("app", "restart_in_place", 0.6, True)


def test_stall_is_restart_in_place_and_holds_when_collectors_are_down():
    s = signal(signal="stall", source="pod", node=None, job_id="3f9a1c2e", generation=3)
    v = rules.judge(s, True)
    assert (v.category, v.action, v.confidence, v.matched) == ("app", "restart_in_place", 0.6, True)
    assert rules.judge(s, False).action == "hold"


@pytest.mark.parametrize("xid, expected", [
    (64, ("hw", "reset_then_migrate", 0.85)),       # NVIDIA 카탈로그 즉시 조치 RESET_GPU
    (94, ("hw", "restart_in_place", 0.8)),          # RESTART_APP
    (95, ("hw", "reset_then_migrate", 0.85)),       # RESET_GPU
    (119, ("driver", "reset_then_migrate", 0.5)),   # RESET_GPU, 원인 후보가 넓어 confidence 낮음
    (32, ("app", "restart_in_place", 0.7)),         # RESTART_APP, 카탈로그 Parsing Policy가 31과 함께 User-App
    (8, ("driver", "restart_in_place", 0.6)),       # RESTART_APP
    (183, ("driver", "restart_in_place", 0.6)),     # RESTART_APP
    (140, ("hw", "reset_then_migrate", 0.85)),      # RESET_GPU
    (175, ("hw", "reset_then_migrate", 0.85)),      # RESET_GPU
    (62, ("hw", "reset_then_migrate", 0.7)),        # RESET_GPU
    (158, ("hw", "reset_then_migrate", 0.7)),       # RESET_GPU
    (120, ("driver", "reset_then_migrate", 0.5)),   # RESET_GPU, 119의 짝
    (184, ("driver", "reset_then_migrate", 0.5)),   # RESET_GPU
    (38, ("driver", "none", 0.9)),                  # IGNORE → 기록만
    (154, ("driver", "none", 0.9)),                 # 복구 힌트. 조치는 같이 난 Xid가 정한다
    (171, ("hw", "none", 0.9)),                     # 48 보조 정보
])
def test_xid_catalog_rows(xid, expected):
    v = rules.judge(signal(xid=xid), True)
    assert (v.category, v.action, v.confidence) == expected and v.matched


def test_unknown_xid_holds():
    v = rules.judge(signal(xid=999), True)
    assert (v.category, v.action, v.matched) == ("hw", "hold", False)


def test_collector_down_keeps_category():
    v = rules.judge(signal(xid=13), False)
    assert (v.category, v.action, v.confidence) == ("app", "hold", 0.5)


# 손해 = 남은 스텝 × (느린 step − 정상 step). 예시의 손해(fault-event.md 5절)가 나오게 넣는다: 07 = 2,880초 · 09 = 240초
@pytest.mark.parametrize("name, remaining", [("07-straggler-evacuate", 4800), ("09-straggler-hold", 400)])
def test_straggler_examples(name, remaining):
    ex = json.loads((EXAMPLES / f"{name}.json").read_text(encoding="utf-8"))
    s = signal(signal="straggler", source="straggler", node=ex["node"], ratio=ex["raw"]["value"])
    evidence, worth = rules.straggler_evidence(ex["node"], 720, remaining, (1.6, 1.0))
    v = rules.judge(s, ex["collector_healthy"], worth=worth)
    assert evidence == ex["straggler_evidence"]
    assert (v.category, v.action, v.confidence) == (ex["category"], ex["suggested_action"], ex["confidence"])


@pytest.mark.parametrize("duration, remaining, steps, expected", [
    (179, 4800, (1.6, 1.0), False),     # 손해는 충분하지만 3분을 못 채움
    (180, 1000, (1.6, 1.0), True),      # 손해 600 = 2 × 300 (경계)
    (180, 999, (1.6, 1.0), False),
    (720, 4800, (1.0, 1.6), False),     # 지금이 오히려 빠르다 → 음수
])
def test_straggler_worth_needs_duration_and_twice_the_cost(duration, remaining, steps, expected):
    evidence, worth = rules.straggler_evidence("n1", duration, remaining, steps)
    assert worth is expected and type(evidence["estimated_gain_seconds"]) is int


@pytest.mark.parametrize("remaining, steps", [(None, (1.6, 1.0)), (4800, None)])
def test_straggler_without_inputs_has_no_evidence_and_holds(remaining, steps):
    evidence, worth = rules.straggler_evidence("n1", 720, remaining, steps)
    assert (evidence, worth) == (None, False)
    v = rules.judge(signal(signal="straggler", source="straggler"), True, worth=worth)
    assert (v.category, v.action) == ("straggler", "hold")


def test_worth_does_not_touch_other_signals():
    assert rules.judge(signal(xid=79), True, worth=False).action == "isolate_migrate"


# ---------- 쫓겨난(Evicted) Pod: 줄이 없는 장애라 Pod 상태로 가른다 (GPU-191) ----------
JOB_FAILED = dict(signal="job_failed", source="pod", node=None, job_id="3f9a1c2e", generation=3)


def test_evicted_for_its_own_limit_is_infra_and_restarts():
    # 볼륨 한도 초과: 다시 띄우면 볼륨이 비워진다(11/30 주입 ⑫에서 같은 노드 재시작으로 복구)
    v = rules.judge(signal(**JOB_FAILED), True, evicted="pod")
    assert (v.category, v.action, v.confidence, v.matched) == ("infra", "restart_in_place", 0.8, True)


def test_evicted_from_a_node_under_pressure_is_held():
    # 노드 디스크 · 메모리 부족: 같은 노드에 다시 띄우면 또 쫓겨난다. 컨트롤러는 Pod 사건을 다른 노드로 못 보낸다
    v = rules.judge(signal(**JOB_FAILED), True, evicted="node")
    assert (v.category, v.action, v.confidence) == ("infra", "hold", 0.5)


def test_oom_wins_over_evicted():
    assert rules.judge(signal(**JOB_FAILED), True, oom=True, evicted="pod").action == "refuse"


def test_node_wide_oom_is_infra_restart_even_when_the_reason_is_oomkilled():
    # 노드 전체 메모리가 바닥나 커널이 죽였다: 한도 안에서 쓴 학습의 탓이 아니다 → 거절하지 않고 다시 띄운다 (GPU-222)
    v = rules.judge(signal(signal="pod_exit", source="pod", pod="p", reason="OOMKilled"), True, node_oom=True)
    assert (v.category, v.action, v.confidence) == ("infra", "restart_in_place", 0.8)
    assert rules.judge(signal(**JOB_FAILED), True, node_oom=True).action == "restart_in_place"
    assert rules.judge(signal(xid=79), True, node_oom=True).action == "isolate_migrate"     # 다른 신호는 안 건드린다


def test_evicted_does_not_touch_other_signals():
    assert rules.judge(signal(xid=79), True, evicted="pod").action == "isolate_migrate"


def test_evicted_with_collector_down_is_hold():
    v = rules.judge(signal(**JOB_FAILED), False, evicted="pod")
    assert (v.category, v.action) == ("infra", "hold")


def test_failure_on_a_rebalanced_node_is_infra_and_restarts():
    # 노드그룹이 재조정 권고로 노드를 바꿨다: 원인은 노드, 조치는 그대로(대체 노드가 이미 떠 있다, 11/30 시험 기록 #12)
    v = rules.judge(signal(**JOB_FAILED), True, rebalanced=True)
    assert (v.category, v.action, v.confidence, v.matched) == ("infra", "restart_in_place", 0.8, True)
    # 메모리 부족 · 쫓겨남이 먼저다
    assert rules.judge(signal(**JOB_FAILED), True, oom=True, rebalanced=True).action == "refuse"
    assert rules.judge(signal(**JOB_FAILED), True, evicted="node", rebalanced=True).action == "hold"


# --- 사이트 신호의 원인 구분 (GPU-220, docs/fault-event.md 2.2절) ---

def readings(up=2, total=2, running=5, impaired=0, age=20):
    return {"observed_at": TS, "vpn_tunnels_up": up, "vpn_tunnels_total": total, "instances_running": running,
            "instances_impaired": impaired, "aws_observed_at": None if age is None else TS.timestamp() - age}


@pytest.mark.parametrize("r, cause", [
    (readings(up=0), "management_path"),                    # 터널 전부 DOWN, 인스턴스 정상 = VPN 단절
    (readings(running=0), "eks"),                           # 터널 UP, 인스턴스 없음 = EKS 장애
    (readings(running=5, impaired=5), "eks"),               # running이어도 전부 상태 검사 이상
    (readings(), "undetermined"),                           # 둘 다 정상인데 지표만 끊김
    (readings(up=0, running=0), "undetermined"),            # 둘 다 이상
    (readings(up=0, total=0), "undetermined"),              # VPN 연결 자체가 없다(지워짐)
    (readings(up=0, age=61), "undetermined"),               # AWS 조회가 60초 넘게 실패 = 낡은 근거
    (readings(up=0, age=None), "undetermined"),             # 조회 성공 시각을 모름
    (readings(up=0, running=None), "undetermined"),         # 그 클러스터의 인스턴스 지표가 없음
])
def test_site_cause(r, cause):
    assert rules.site_evidence(r)["cause"] == cause


def test_site_evidence_carries_readings():
    e = rules.site_evidence(readings(up=0))
    assert e == {"state": "down", "cause": "management_path", "observed_at": "2026-11-18T14:02:11Z",
                 "vpn_tunnels_up": 0, "vpn_tunnels_total": 2, "instances_running": 5, "instances_impaired": 0,
                 "aws_observed_at": "2026-11-18T14:01:51Z"}
    assert rules.site_evidence(readings(age=None))["aws_observed_at"] is None


@pytest.mark.parametrize("cause, expected", [
    ("management_path", ("network", "hold", 0.8)),          # 예시 12
    ("eks", ("site", "fence_evacuate", 0.9)),
    ("undetermined", ("site", "hold", 0.5)),                # 원인을 모르면 대피를 시작하지 않는다
    (None, ("site", "fence_evacuate", 0.7)),                # 꺼져 있을 때
])
def test_site_verdict_by_cause(cause, expected):
    # 사이트 신호는 수집 경로가 죽어 있어도(collector_healthy=False) 판정 표의 값 그대로다
    v = rules.judge(signal(signal="site", source="site", node=None), False, site_cause=cause)
    assert (v.category, v.action, v.confidence) == expected
    ex = json.loads((EXAMPLES / "12-network-vpn-hold.json").read_text(encoding="utf-8"))
    if cause == ex["site_evidence"]["cause"]:
        assert expected == (ex["category"], ex["suggested_action"], ex["confidence"])


@pytest.mark.parametrize("r, expected", [
    (readings(), True),                                     # 터널 UP · 정상 인스턴스 있음
    (readings(up=0), False),                                # 터널이 아직 전부 DOWN
    (readings(running=0), False),                           # 인스턴스가 없다
    (readings(running=5, impaired=5), False),               # 전부 상태 검사 이상
    (readings(age=61), None),                               # 근거가 낡았다 = 판단 못 함
    (readings(age=None), None),
    (readings(running=None), None),
])
def test_site_back(r, expected):
    assert rules.site_back(r) is expected
