"""Pod 종료 신호의 30초 대기와 의도된 종료 거르기 (docs/classifier.md 4절). 시각은 전부 손으로 준다."""
import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from classifier import pipeline as p
from classifier.event import Context
from classifier.intended import Lifecycle
from classifier.publish import Publisher
from classifier.rules import Rules

T0 = datetime(2026, 11, 18, 14, 2, 11, tzinfo=timezone.utc)     # Pod가 끝난 시각
GPU = "GPU-b850f46d-d5ea-c752-ddf3-c4453e44d3f7"
JOB, GEN = "3f9a1c2e", 3


def at(seconds: int) -> datetime:
    return T0 + timedelta(seconds=seconds)


class FakeProducer:
    def __init__(self):
        self.sent, self.fail = [], False

    def produce(self, topic, *, key, value, headers, on_delivery):
        if not self.fail:
            self.sent.append(json.loads(value))
        on_delivery("broker down" if self.fail else None, None)

    def flush(self, timeout):
        return 0


def pod_exit(rank=0, code="137", ts=T0, generation=GEN):
    return {"status": "firing",
            "labels": {"alertname": "TrainerExited", "pipeline": "failover", "signal": "pod_exit", "cluster": "eks-a",
                       "node": f"node-{rank}", "pod": f"job-{JOB}-g{generation:04d}-w-0-{rank}", "reason": "Error", "exit_code": code},
            "annotations": {"event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ")}}


def job_failed(ts=T0, generation=GEN):
    return {"status": "firing",
            "labels": {"alertname": "FailoverJobFailed", "pipeline": "failover", "signal": "job_failed", "cluster": "eks-a",
                       "job_id": JOB, "generation": str(generation)},
            "annotations": {"event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"), "log_line": "jobset failed"}}


def xid(number="79", rank=0, ts=T0):
    return {"status": "firing",
            "labels": {"alertname": "GpuXid", "pipeline": "failover", "signal": "xid", "source": "dmesg",
                       "cluster": "eks-a", "node": f"node-{rank}", "gpu_uuid": GPU, "xid": number},
            "annotations": {"event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ")}}


def lifecycle_event(type_, generation=GEN):
    return {"event_id": f"job-{JOB}-g{generation:04d}-x", "schema_version": 1, "type": type_,
            "occurred_at": "2026-11-18T14:02:00Z", "job_id": JOB, "generation": generation, "payload": {}}


@pytest.fixture
def env():
    fake, life = FakeProducer(), Lifecycle()
    life.healthy = True

    def enrich(s):      # Pod 이름에서 세대를 읽는 가짜 Mimir. Xid는 같은 작업 · 세대의 노드에서 났다고 본다
        generation = int(s.pod.split("-g")[1][:4]) if s.pod else (s.generation or GEN)
        return Context(az="us-east-2a", collector_healthy=True, job_id=JOB, generation=generation)

    return p.Pipeline(Rules.load(), Publisher(fake, "abc1234"), enrich, life), fake, life


def test_waits_30s_then_publishes(env):
    pipe, fake, _ = env
    assert pipe.handle(pod_exit(), at(10)) == p.DEFERRED
    assert pipe.handle(pod_exit(), at(12)) == p.DEFERRED and len(pipe.pending) == 1     # 재전송은 한 번만 기다린다
    pipe.flush(at(29))
    assert fake.sent == []
    pipe.flush(at(30))
    payload = fake.sent[0]["payload"]
    assert (payload["source"], payload["category"], payload["suggested_action"], payload["raw"]["exit_code"]) == (
        "pod", "app", "restart_in_place", 137)
    assert pipe.pending == []


def test_late_signal_is_judged_at_once(env):
    pipe, fake, _ = env
    assert pipe.handle(pod_exit(), at(45)) == p.PUBLISHED


@pytest.mark.parametrize("type_", ["job.fenced", "job.cancelled"])
def test_intended_termination_is_dropped(env, type_):
    pipe, fake, life = env
    pipe.handle(pod_exit(), at(10))
    life.apply(lifecycle_event(type_), at(15))      # 기다리는 동안 도착
    pipe.flush(at(30))
    assert fake.sent == [] and pipe.pending == []
    assert pipe.handle(pod_exit(rank=1), at(45)) == p.INTENDED


def test_job_failed_is_not_intended(env):
    """장애로 JobSet이 Failed가 되면 그 세대의 끝 사건은 job.failed뿐이다. 거르면 진짜 장애가 가려진다."""
    pipe, fake, life = env
    life.apply(lifecycle_event("job.failed"), at(5))
    assert pipe.handle(pod_exit(), at(45)) == p.PUBLISHED


def test_other_generation_fenced_does_not_hide_this_one(env):
    pipe, _, life = env
    life.apply(lifecycle_event("job.fenced", generation=GEN - 1), at(5))
    assert pipe.handle(pod_exit(), at(45)) == p.PUBLISHED


def test_older_generation_exit_is_stale(env):
    pipe, fake, life = env
    life.apply(lifecycle_event("job.submitted", generation=GEN + 1), at(5))
    assert pipe.handle(pod_exit(), at(45)) == p.STALE
    assert fake.sent == []


def test_cause_arriving_during_wait_absorbs_pod_exits(env):
    """Xid로 한 랭크가 죽고 다른 랭크가 따라 죽는다. 이벤트는 Xid 하나, Pod 종료는 correlated로."""
    pipe, fake, _ = env
    pipe.handle(pod_exit(rank=1), at(5))
    pipe.handle(pod_exit(rank=2), at(6))
    assert pipe.handle(xid(), at(8)) == p.PUBLISHED
    payload = fake.sent[0]["payload"]
    assert payload["suggested_action"] == "isolate_migrate"
    assert [c["source"] for c in payload["correlated"]] == ["pod", "pod"]
    assert pipe.pending == []
    pipe.flush(at(40))
    assert len(fake.sent) == 1


def test_pod_exit_after_cause_is_absorbed(env):
    pipe, fake, _ = env
    pipe.handle(xid(), at(2))
    assert pipe.handle(pod_exit(rank=1), at(10)) == p.DEFERRED
    pipe.flush(at(31))
    assert pipe.handle(pod_exit(rank=2), at(120)) == p.ABSORBED     # 그 세대는 이미 복구 대상이다
    assert len(fake.sent) == 1


def test_warning_xid_does_not_absorb(env):
    """Xid 63은 기록만 한다(action none). 그 뒤의 Pod 종료는 따로 판정해야 한다."""
    pipe, fake, _ = env
    pipe.handle(pod_exit(rank=1), at(5))
    pipe.handle(xid("63"), at(8))
    assert fake.sent[0]["payload"]["correlated"] == [] and len(pipe.pending) == 1
    pipe.flush(at(30))
    assert [e["payload"]["suggested_action"] for e in fake.sent] == ["none", "restart_in_place"]


def test_lifecycle_not_readable_holds(env):
    pipe, fake, life = env
    life.healthy = False
    assert pipe.handle(pod_exit(), at(45)) == p.PUBLISHED
    assert (fake.sent[0]["type"], fake.sent[0]["payload"]["suggested_action"]) == ("fault.held", "hold")


def test_unresolved_job_holds():
    fake, life = FakeProducer(), Lifecycle()
    life.healthy = True
    pipe = p.Pipeline(Rules.load(), Publisher(fake, "abc1234"),
                      lambda s: Context(az="us-east-2a", collector_healthy=True), life)
    assert pipe.handle(pod_exit(), at(45)) == p.PUBLISHED
    assert fake.sent[0]["payload"]["suggested_action"] == "hold"


def test_failed_publish_after_wait_is_retried(env):
    pipe, fake, _ = env
    pipe.handle(pod_exit(), at(10))
    fake.fail = True
    pipe.flush(at(30))
    assert len(pipe.pending) == 1
    fake.fail = False
    pipe.flush(at(34))
    assert fake.sent == []          # 5초 뒤에 다시
    pipe.flush(at(35))
    assert len(fake.sent) == 1 and pipe.pending == []


def test_restore_after_restart(env):
    """재시작 뒤 Kafka에서 읽은 이벤트를 되돌리면, 다시 온 알람이 새 사건으로 나가지 않는다."""
    pipe, fake, life = env
    pipe.handle(xid(), at(2))
    fresh = p.Pipeline(pipe.rules, pipe.publisher, pipe.enrich, life)
    fresh.restore(fake.sent[0])
    fresh.restore({"payload": {"dedup_key": "깨진 메시지"}})        # 건너뛴다
    forged = json.loads(json.dumps(fake.sent[0]))
    forged["source"] = "someone-else"                               # 분류기가 낸 것이 아니면 기억에 넣지 않는다
    forged["payload"]["dedup_key"] = "node-9|48|1795010531"
    fresh.restore(forged)
    assert fresh.dedup.decide("node-9", "48", T0, "reset_then_migrate").kind == "new"
    assert fresh.handle(xid(), at(60)) == p.DUPLICATE
    assert fresh.handle(pod_exit(rank=1), at(60)) == p.ABSORBED
    assert len(fake.sent) == 1


def test_two_pods_on_one_node_are_two_incidents(env):
    """중복 제거 대상은 노드가 아니라 Pod다. 같은 노드에서 거의 동시에 끝난 다른 작업의 Pod를 삼키지 않는다."""
    pipe, fake, _ = env
    first, second = pod_exit(rank=0), pod_exit(rank=1)
    second["labels"]["node"] = first["labels"]["node"]
    found = pipe.enrich
    pipe.enrich = lambda s: replace(found(s), job_id="other" if s.pod.endswith("-1") else JOB)
    assert [pipe.handle(a, at(45)) for a in (first, second, first)] == [p.PUBLISHED, p.PUBLISHED, p.DUPLICATE]


# ---------- 한 작업의 랭크들이 같이 죽음: 같은 조치면 사건 1건 (GPU-220, 11/30 · 12/01 주입) ----------
def test_ranks_of_one_job_dying_together_are_one_incident(env):
    pipe, fake, _ = env
    assert [pipe.handle(pod_exit(rank=r), at(10)) for r in (0, 1, 2)] == [p.DEFERRED] * 3
    pipe.flush(at(30))
    assert len(fake.sent) == 1 and pipe.pending == []
    assert pipe.handle(pod_exit(rank=3), at(60)) == p.ABSORBED         # 늦게 온 랭크도
    assert pipe.handle(pod_exit(rank=0, generation=GEN + 1), at(90)) == p.PUBLISHED    # 다음 세대는 새 사건


@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
def test_ranks_with_different_actions_are_both_published(env, order):
    """랭크 0은 메모리 부족(refuse), 랭크 1은 그 여파로 죽었다(restart_in_place). 어느 쪽이 먼저 판정돼도 refuse가 나간다."""
    pipe, fake, _ = env
    alerts = {0: oom_killed(0), 1: pod_exit(rank=1)}
    assert [pipe.handle(alerts[r], at(45)) for r in order] == [p.PUBLISHED, p.PUBLISHED]
    assert sorted(e["payload"]["suggested_action"] for e in fake.sent) == ["refuse", "restart_in_place"]
    assert pipe.handle(oom_killed(2), at(46)) == p.ABSORBED             # 같은 조치는 한 번만


def test_held_exit_does_not_absorb_the_next_rank(env):
    """hold는 복구를 부르지 않아 사건으로 기억하지 않는다. 다음 랭크의 신호는 따로 판정한다."""
    pipe, fake, life = env
    life.healthy = False
    assert pipe.handle(pod_exit(rank=0), at(45)) == p.PUBLISHED
    life.healthy = True
    assert pipe.handle(pod_exit(rank=1), at(46)) == p.PUBLISHED
    assert [e["payload"]["suggested_action"] for e in fake.sent] == ["hold", "restart_in_place"]


def test_restore_remembers_the_action_of_an_exit_event(env):
    pipe, fake, life = env
    pipe.handle(pod_exit(rank=0), at(45))
    fresh = p.Pipeline(pipe.rules, pipe.publisher, pipe.enrich, life)
    fresh.restore(fake.sent[0])
    assert fresh.handle(pod_exit(rank=1), at(60)) == p.ABSORBED
    assert fresh.handle(oom_killed(1), at(61)) == p.PUBLISHED           # 조치가 다르면 낸다


def test_pending_is_bounded(env, monkeypatch):
    pipe, fake, _ = env
    monkeypatch.setattr(p, "MAX_PENDING", 2)
    assert [pipe.handle(pod_exit(rank=r), at(10)) for r in range(3)] == [p.DEFERRED, p.DEFERRED, p.PUBLISHED]
    assert len(pipe.pending) == 2 and fake.sent[0]["payload"]["suggested_action"] == "hold"


# 사이트: 클러스터 1건 → 그때 돌던 작업마다 사건 1건 (docs/classifier.md 2절)
OTHER = "7c1d0b2a"


def site(ts=T0):
    return {"status": "firing",
            "labels": {"alertname": "FailoverSiteDown", "pipeline": "failover", "signal": "site", "cluster": "eks-a"},
            "annotations": {"event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ")}}


def site_pipe(jobs, fake=None):
    fake, life = fake or FakeProducer(), Lifecycle()
    life.healthy = True
    pipe = p.Pipeline(Rules.load(), Publisher(fake, "abc1234"),
                      lambda s: Context(az="unknown", collector_healthy=False, jobs=jobs), life)
    return pipe, fake, life


def test_site_is_one_event_per_job():
    pipe, fake, _ = site_pipe(((JOB, GEN), (OTHER, 1)))
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    payloads = [m["payload"] for m in fake.sent]
    assert [(e["job_id"], e["generation"], e["suggested_action"]) for e in payloads] == [
        (JOB, GEN, "fence_evacuate"), (OTHER, 1, "fence_evacuate")]
    epoch = int(T0.timestamp())
    assert [e["dedup_key"] for e in payloads] == [f"eks-a/{JOB}|site|{epoch}", f"eks-a/{OTHER}|site|{epoch}"]
    assert pipe.handle(site(), at(210)) == p.DUPLICATE          # Alertmanager 재전송
    assert len(fake.sent) == 2


def test_site_without_jobs_publishes_nothing():
    pipe, fake, _ = site_pipe(())
    assert pipe.handle(site(), at(150)) == p.NO_JOBS
    assert fake.sent == []


def test_site_lookup_failure_publishes_one_without_job():
    """작업을 모르면 job_id 없이 1건. 컨트롤러가 HOLD해 사람이 보게 된다."""
    pipe, fake, _ = site_pipe(None)
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (len(fake.sent), e["job_id"], e["dedup_key"]) == (1, None, f"eks-a|site|{int(T0.timestamp())}")


def test_site_skips_fenced_cancelled_and_stale_jobs():
    third = "9e8f7a6b"
    pipe, fake, life = site_pipe(((JOB, GEN), (OTHER, 1), (third, 2)))
    life.apply(lifecycle_event("job.fenced"), at(5))                                    # JOB 세대 3 펜싱
    life.apply({**lifecycle_event("job.cancelled", 1), "job_id": OTHER}, at(5))        # OTHER 사용자 중단
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    assert [m["payload"]["job_id"] for m in fake.sent] == [third]
    life.apply({**lifecycle_event("job.submitted", 3), "job_id": third}, at(160))      # 이미 새 세대가 있다
    pipe2, fake2, _ = site_pipe(((third, 2),))
    pipe2.lifecycle = life
    assert pipe2.handle(site(), at(170)) == p.NO_JOBS


def test_site_partial_publish_failure_is_retried():
    """두 번째 작업만 못 냈다 → 503으로 다시 받고, 첫 번째는 중복으로 걸러져 두 번째만 나간다."""
    class FailSecond(FakeProducer):
        def produce(self, topic, *, key, value, headers, on_delivery):
            self.fail = len(self.sent) == 1 and not self.retried
            super().produce(topic, key=key, value=value, headers=headers, on_delivery=on_delivery)
    fake = FailSecond()
    fake.retried = False
    pipe, _, _ = site_pipe(((JOB, GEN), (OTHER, 1)), fake)
    assert pipe.handle(site(), at(150)) == p.PUBLISH_FAILED
    assert [m["payload"]["job_id"] for m in fake.sent] == [JOB]
    fake.retried = True
    assert pipe.handle(site(), at(165)) == p.PUBLISHED
    assert [m["payload"]["job_id"] for m in fake.sent] == [JOB, OTHER]


def test_site_holds_when_lifecycle_is_unreadable():
    """펜싱 · 중단 기록을 못 읽으면 취소된 작업인지 모른다 → 작업마다 내되 hold (Pod 종료와 같은 기준)."""
    pipe, fake, life = site_pipe(((JOB, GEN), (OTHER, 1)))
    life.healthy = False
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    assert [(m["type"], m["payload"]["job_id"], m["payload"]["suggested_action"]) for m in fake.sent] == [
        ("fault.held", JOB, "hold"), ("fault.held", OTHER, "hold")]



# GPU 노드 소실: 노드 1건 → 그 노드에서 돌던 작업의 사건 1건 (docs/classifier.md 2절)
def node_lost(node="node-0", ts=T0):
    return {"status": "firing",
            "labels": {"alertname": "FailoverGpuNodeLost", "pipeline": "failover", "signal": "node_lost",
                       "cluster": "eks-a", "node": node},
            "annotations": {"event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ")}}


def node_pipe(jobs, collector_healthy=True):
    fake, life = FakeProducer(), Lifecycle()
    life.healthy = True
    pipe = p.Pipeline(Rules.load(), Publisher(fake, "abc1234"),
                      lambda s: Context(az="us-east-2a", collector_healthy=collector_healthy, jobs=jobs), life)
    return pipe, fake, life


def test_node_lost_is_isolate_migrate_for_the_job_on_it():
    pipe, fake, _ = node_pipe(((JOB, GEN),))
    assert pipe.handle(node_lost(), at(90)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (e["source"], e["category"], e["suggested_action"], e["job_id"], e["generation"], e["node"]) == (
        "node", "infra", "isolate_migrate", JOB, GEN, "node-0")
    assert e["dedup_key"] == f"node-0|node|{int(T0.timestamp())}"
    assert pipe.handle(node_lost(), at(150)) == p.DUPLICATE         # Alertmanager 재전송
    assert pipe.handle(node_lost("node-1"), at(150)) == p.PUBLISHED  # 같은 작업의 다른 노드 = 노드마다 1건
    assert len(fake.sent) == 2


def test_node_lost_without_job_publishes_nothing():
    """예비 노드처럼 학습 작업이 없던 노드. job_id 없이 내면 컨트롤러가 HOLD해 Slack이 울린다."""
    pipe, fake, _ = node_pipe(())
    assert pipe.handle(node_lost(), at(90)) == p.NO_JOBS
    assert fake.sent == []


@pytest.mark.parametrize("jobs", [None, ((JOB, GEN), (OTHER, 1))])
def test_node_lost_unknown_job_publishes_one_without_job(jobs):
    """조회 실패 · 작업이 여럿 → 어느 작업인지 모른다. job_id 없이 1건 → 컨트롤러 HOLD → 사람이 본다."""
    pipe, fake, _ = node_pipe(jobs)
    assert pipe.handle(node_lost(), at(90)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (len(fake.sent), e["job_id"], e["suggested_action"]) == (1, None, "isolate_migrate")


def test_node_lost_skips_fenced_and_stale_jobs():
    pipe, fake, life = node_pipe(((JOB, GEN),))
    life.apply(lifecycle_event("job.fenced"), at(5))
    assert pipe.handle(node_lost(), at(90)) == p.INTENDED
    pipe, fake, life = node_pipe(((JOB, GEN),))
    life.apply(lifecycle_event("job.submitted", GEN + 1), at(5))
    assert pipe.handle(node_lost(), at(90)) == p.STALE
    assert fake.sent == []


def test_node_lost_holds_when_lifecycle_is_unreadable():
    pipe, fake, life = node_pipe(((JOB, GEN),))
    life.healthy = False
    assert pipe.handle(node_lost(), at(90)) == p.PUBLISHED
    assert (fake.sent[0]["type"], fake.sent[0]["payload"]["suggested_action"]) == ("fault.held", "hold")


def test_node_lost_holds_when_cluster_collectors_are_down():
    pipe, fake, _ = node_pipe(((JOB, GEN),), collector_healthy=False)
    assert pipe.handle(node_lost(), at(90)) == p.PUBLISHED
    assert fake.sent[0]["payload"]["suggested_action"] == "hold"


def test_pod_exit_after_node_lost_is_absorbed():
    """노드가 사라진 뒤 그 작업 Pod의 종료가 알람으로 오면 결과이지 새 사건이 아니다."""
    pipe, fake, _ = node_pipe(((JOB, GEN),))
    pipe.enrich = lambda s: Context(az="us-east-2a", collector_healthy=True, job_id=JOB, generation=GEN,
                                    jobs=((JOB, GEN),) if s.signal == "node_lost" else None)
    assert pipe.handle(node_lost(), at(90)) == p.PUBLISHED
    assert pipe.handle(pod_exit(), at(100)) == p.ABSORBED
    assert len(fake.sent) == 1



# ---------- 작업 실패(job_failed): 죽은 Pod가 지워져 Pod 종료 알람이 못 본 경우 (GPU-220) ----------
def test_job_failed_waits_30s_then_publishes_one_event_without_node(env):
    pipe, fake, _ = env
    assert pipe.handle(job_failed(), at(10)) == p.DEFERRED
    assert pipe.handle(job_failed(), at(25)) == p.DEFERRED and len(pipe.pending) == 1     # Alertmanager 재전송
    pipe.flush(at(30))
    payload = fake.sent[0]["payload"]
    assert (payload["source"], payload["node"], payload["job_id"], payload["generation"], payload["suggested_action"]) == (
        "pod", None, JOB, GEN, "restart_in_place")
    assert payload["dedup_key"].startswith(f"eks-a/{JOB}/g{GEN}|pod|")
    assert pipe.handle(job_failed(), at(90)) == p.DUPLICATE         # 알람은 3분 울린다. 다시 와도 한 건
    assert len(fake.sent) == 1


def test_job_failed_after_pod_exit_event_is_absorbed(env):
    """Pod 종료 알람이 먼저 봤으면 작업 실패는 같은 일이다."""
    pipe, fake, _ = env
    assert pipe.handle(pod_exit(), at(45)) == p.PUBLISHED
    assert pipe.handle(job_failed(), at(50)) == p.ABSORBED
    assert len(fake.sent) == 1


def test_pod_exit_after_job_failed_event_is_absorbed(env):
    pipe, fake, _ = env
    assert pipe.handle(job_failed(), at(45)) == p.PUBLISHED
    assert pipe.handle(pod_exit(rank=1), at(50)) == p.ABSORBED
    assert len(fake.sent) == 1


def test_both_waiting_publish_only_one(env):
    pipe, fake, _ = env
    pipe.handle(pod_exit(), at(5))
    pipe.handle(job_failed(), at(6))
    pipe.flush(at(31))
    assert len(fake.sent) == 1 and pipe.pending == []


@pytest.mark.parametrize("type_", ["job.fenced", "job.cancelled"])
def test_job_failed_of_intended_termination_is_dropped(env, type_):
    pipe, fake, life = env
    life.apply(lifecycle_event(type_), at(5))
    assert pipe.handle(job_failed(), at(45)) == p.INTENDED
    assert fake.sent == []


def test_job_failed_of_older_generation_is_stale(env):
    pipe, fake, life = env
    life.apply(lifecycle_event("job.submitted", generation=GEN + 1), at(5))
    assert pipe.handle(job_failed(), at(45)) == p.STALE


def test_job_failed_after_cause_is_absorbed(env):
    """Xid로 이미 복구 대상이 된 세대의 JobSet 실패는 결과다."""
    pipe, fake, _ = env
    assert pipe.handle(xid(), at(2)) == p.PUBLISHED
    assert pipe.handle(job_failed(), at(45)) == p.ABSORBED


def test_job_failed_holds_when_lifecycle_is_unreadable(env):
    pipe, fake, life = env
    life.healthy = False
    assert pipe.handle(job_failed(), at(45)) == p.PUBLISHED
    assert fake.sent[0]["payload"]["suggested_action"] == "hold"


def test_next_generation_job_failed_is_a_new_event(env):
    pipe, fake, _ = env
    assert pipe.handle(job_failed(), at(45)) == p.PUBLISHED
    assert pipe.handle(job_failed(ts=at(600), generation=GEN + 1), at(660)) == p.PUBLISHED
    assert len(fake.sent) == 2


def test_restore_remembers_job_failed_event(env):
    """대장이 바뀐 뒤에도, 이미 낸 작업 실패 사건의 세대에 뒤늦게 온 Pod 종료를 새 사건으로 내지 않는다."""
    pipe, fake, life = env
    pipe.handle(job_failed(), at(45))
    fresh = p.Pipeline(pipe.rules, pipe.publisher, pipe.enrich, life)
    fresh.restore(fake.sent[0])
    assert fresh.handle(job_failed(), at(60)) == p.DUPLICATE
    assert fresh.handle(pod_exit(rank=1), at(60)) == p.ABSORBED
    assert len(fake.sent) == 1


def test_restore_tells_job_failed_by_dedup_key_not_by_missing_node(env):
    """작업 실패 사건에 노드가 채워져 있어도(GPU-288) 작업 실패로 되돌린다. 구분은 dedup_key 대상의 모양이다."""
    pipe, fake, life = env
    pipe.handle(job_failed(), at(45))
    sent = json.loads(json.dumps(fake.sent[0]))
    sent["payload"]["node"] = "node-1"
    fresh = p.Pipeline(pipe.rules, pipe.publisher, pipe.enrich, life)
    fresh.restore(sent)
    assert fresh.exits[(JOB, GEN)][0] == "job_failed"
    assert fresh.handle(pod_exit(rank=1), at(60)) == p.ABSORBED


# ---------- 학습 멈춤(stall): trainer는 살아 있는데 step이 90초째 안 오른다 (GPU-284) ----------
def stall(ts=T0, generation=GEN):
    return {"status": "firing",
            "labels": {"alertname": "FailoverTrainingStalled", "pipeline": "failover", "signal": "stall", "cluster": "eks-a",
                       "job_id": JOB, "generation": str(generation)},
            "annotations": {"event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                            "log_line": "train_current_step: no progress for 90s while trainer is running"}}


def test_stall_publishes_at_once_one_restart_event_per_job_generation(env):
    """기다리지 않고 바로 낸다. 멈춘 동안 알람이 다시 와도 한 건이다."""
    pipe, fake, _ = env
    assert pipe.handle(stall(), at(105)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (e["source"], e["category"], e["suggested_action"], e["node"], e["job_id"], e["generation"]) == (
        "pod", "app", "restart_in_place", None, JOB, GEN)
    assert e["dedup_key"].startswith(f"eks-a/{JOB}/g{GEN}|stall|")
    assert (e["raw"]["metric"], e["raw"]["value"]) == ("train_current_step", None)
    assert e["raw"]["log_line"].startswith("train_current_step")
    assert pipe.handle(stall(), at(165)) == p.DUPLICATE
    assert pipe.handle(stall(), at(225)) == p.DUPLICATE
    assert len(fake.sent) == 1


def test_exits_of_a_stalled_generation_are_results_not_new_events(env):
    """멈춤 사건으로 컨트롤러가 작업을 내리면 Pod 종료 · 작업 실패가 뒤따른다. 새 사건이 아니다."""
    pipe, fake, _ = env
    assert pipe.handle(stall(), at(105)) == p.PUBLISHED
    assert pipe.handle(pod_exit(ts=at(150)), at(190)) == p.ABSORBED
    assert pipe.handle(job_failed(ts=at(150)), at(190)) == p.ABSORBED
    assert len(fake.sent) == 1


def test_stall_after_another_event_of_the_generation_is_absorbed(env):
    """그 세대에 이미 사건을 냈으면(종료 · Xid) 멈춤은 그 장애의 한 모습이다."""
    pipe, fake, _ = env
    assert pipe.handle(pod_exit(), at(45)) == p.PUBLISHED
    assert pipe.handle(stall(ts=at(10)), at(115)) == p.ABSORBED
    assert pipe.handle(xid(), at(46)) == p.PUBLISHED
    assert pipe.handle(stall(ts=at(10)), at(175)) == p.ABSORBED
    assert len(fake.sent) == 2


def test_stall_while_an_exit_is_waiting_leaves_it_to_the_exit(env):
    """종료 신호가 판정을 기다리는 중이면 그쪽이 낸다(메모리 부족 · 코드 오류는 종료 신호만 안다)."""
    pipe, fake, _ = env
    assert pipe.handle(pod_exit(), at(5)) == p.DEFERRED
    assert pipe.handle(stall(ts=at(-90)), at(10)) == p.ABSORBED
    pipe.flush(at(30))
    assert [e["payload"]["dedup_key"].split("|")[1] for e in fake.sent] == ["pod"]


@pytest.mark.parametrize("type_", ["job.fenced", "job.cancelled"])
def test_stall_of_intended_termination_is_dropped(env, type_):
    pipe, fake, life = env
    life.apply(lifecycle_event(type_), at(5))
    assert pipe.handle(stall(), at(105)) == p.INTENDED
    assert fake.sent == []


def test_stall_of_older_generation_is_stale(env):
    pipe, fake, life = env
    life.apply(lifecycle_event("job.submitted", generation=GEN + 1), at(5))
    assert pipe.handle(stall(), at(105)) == p.STALE


def test_stall_holds_when_lifecycle_is_unreadable(env):
    pipe, fake, life = env
    life.healthy = False
    assert pipe.handle(stall(), at(105)) == p.PUBLISHED
    assert fake.sent[0]["payload"]["suggested_action"] == "hold"


def test_next_generation_stall_is_a_new_event(env):
    """다시 띄운 세대가 또 멈추면 새 사건이다(횟수는 컨트롤러가 센다)."""
    pipe, fake, _ = env
    assert pipe.handle(stall(), at(105)) == p.PUBLISHED
    assert pipe.handle(stall(ts=at(600), generation=GEN + 1), at(705)) == p.PUBLISHED
    assert len(fake.sent) == 2


def test_restore_remembers_a_stall_event_as_a_cause(env):
    """대장이 바뀐 뒤에도 멈춤 사건은 한 건이고, 그 세대의 뒤늦은 종료는 결과다. source가 pod라도 종료 사건으로 되돌리지 않는다."""
    pipe, fake, life = env
    pipe.handle(stall(), at(105))
    fresh = p.Pipeline(pipe.rules, pipe.publisher, pipe.enrich, life)
    fresh.restore(fake.sent[0])
    assert (JOB, GEN) in fresh.causes and (JOB, GEN) not in fresh.exits
    assert fresh.handle(stall(), at(165)) == p.DUPLICATE
    assert fresh.handle(pod_exit(ts=at(150)), at(190)) == p.ABSORBED
    assert len(fake.sent) == 1


def test_stall_is_dropped_unless_enabled(env):
    pipe, fake, life = env
    off = p.Pipeline(pipe.rules, pipe.publisher, pipe.enrich, life, signals=frozenset({"xid", "pod_exit"}))
    assert off.handle(stall(), at(105)) == p.DISABLED
    assert fake.sent == []


def test_job_failed_event_carries_the_node_and_log_line_found_in_logs(env):
    """보강이 찾은 죽은 노드 · 로그 줄이 사건에 실린다(GPU-288). 중복 제거 키는 그대로 작업 · 세대다."""
    pipe, fake, _ = env
    found = pipe.enrich
    pipe.enrich = lambda s: replace(found(s), node="node-1", log_line="failed (exitcode: -9) local_rank: 0")
    assert pipe.handle(job_failed(), at(45)) == p.PUBLISHED
    payload = fake.sent[0]["payload"]
    assert (payload["node"], payload["raw"]["log_line"]) == ("node-1", "failed (exitcode: -9) local_rank: 0")
    assert payload["dedup_key"].startswith(f"eks-a/{JOB}/g{GEN}|pod|")
    assert pipe.handle(pod_exit(rank=1), at(60)) == p.ABSORBED


# ---------- 메모리 부족: 재시도 없이 실패 확정 (GPU-222) ----------
OOM_LINE = "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 2.00 GiB."


def oom_killed(rank=0):
    alert = pod_exit(rank)
    alert["labels"]["reason"] = "OOMKilled"
    return alert


def test_container_oom_is_published_as_refuse(env):
    pipe, fake, _ = env
    assert pipe.handle(oom_killed(), at(45)) == p.PUBLISHED
    payload = fake.sent[0]["payload"]
    assert (payload["category"], payload["suggested_action"]) == ("app", "refuse")


def test_node_wide_oom_is_published_as_infra_restart_with_the_kernel_line(env):
    """종료 사유가 OOMKilled여도 노드 전체 메모리 부족이면 거절하지 않는다 (GPU-222)."""
    pipe, fake, _ = env
    line = "oom-kill:constraint=CONSTRAINT_NONE,nodemask=(null),mems_allowed=0,global_oom,task_memcg=/kubepods.slice/x"
    found = pipe.enrich
    pipe.enrich = lambda s: replace(found(s), node_oom=True, log_line=line)
    assert pipe.handle(oom_killed(), at(45)) == p.PUBLISHED
    payload = fake.sent[0]["payload"]
    assert (payload["category"], payload["suggested_action"], payload["raw"]["log_line"]) == ("infra", "restart_in_place", line)


def test_cuda_oom_from_the_log_is_published_as_refuse_with_the_line(env):
    pipe, fake, _ = env
    found = pipe.enrich
    pipe.enrich = lambda s: replace(found(s), oom=True, log_line=OOM_LINE)
    assert pipe.handle(pod_exit(), at(45)) == p.PUBLISHED
    payload = fake.sent[0]["payload"]
    assert (payload["suggested_action"], payload["raw"]["log_line"]) == ("refuse", OOM_LINE)


def test_code_error_is_published_once_as_refuse_with_the_exception_line(env):
    """두 랭크가 같이 죽어 Pod마다 신호가 와도 사건은 1건이고, 뒤따른 작업 실패 신호도 따로 나가지 않는다 (GPU-356)."""
    pipe, fake, _ = env
    line = "[rank0]: RuntimeError: Failed to find C compiler. Please specify via CC environment variable."
    found = pipe.enrich
    pipe.enrich = lambda s: replace(found(s), code_error=True, log_line=line)
    assert pipe.handle(pod_exit(rank=0), at(45)) == p.PUBLISHED
    assert pipe.handle(pod_exit(rank=1), at(46)) == p.ABSORBED
    assert pipe.handle(job_failed(), at(50)) == p.ABSORBED
    payload, = (m["payload"] for m in fake.sent)
    assert (payload["category"], payload["suggested_action"], payload["raw"]["log_line"]) == ("app", "refuse", line)


def test_job_failed_after_a_refused_pod_exit_is_absorbed(env):
    """refuse도 그 작업 · 세대의 사건이다. 뒤에 온 작업 실패 신호가 restart_in_place로 따로 나가면 안 된다."""
    pipe, fake, _ = env
    assert pipe.handle(oom_killed(), at(45)) == p.PUBLISHED
    assert pipe.handle(job_failed(), at(50)) == p.ABSORBED
    assert len(fake.sent) == 1


def test_oom_without_lifecycle_is_hold(env):
    pipe, fake, life = env
    life.healthy = False
    assert pipe.handle(oom_killed(), at(45)) == p.PUBLISHED
    assert fake.sent[0]["payload"]["suggested_action"] == "hold"


# ---------- 쫓겨난(Evicted) Pod: infra로 내고 노드를 싣는다 (GPU-191) ----------
def test_evicted_job_failure_is_published_as_infra_with_the_node(env):
    pipe, fake, _ = env
    found = pipe.enrich
    pipe.enrich = lambda s: replace(found(s), evicted="pod", node="n7")
    assert pipe.handle(job_failed(), at(45)) == p.PUBLISHED
    payload = fake.sent[0]["payload"]
    assert (payload["category"], payload["suggested_action"], payload["node"], payload["source"]) == \
        ("infra", "restart_in_place", "n7", "pod")


def test_evicted_from_a_pressured_node_is_published_as_hold(env):
    pipe, fake, _ = env
    found = pipe.enrich
    pipe.enrich = lambda s: replace(found(s), evicted="node", node="n7")
    assert pipe.handle(job_failed(), at(45)) == p.PUBLISHED
    payload = fake.sent[0]["payload"]
    assert (payload["category"], payload["suggested_action"]) == ("infra", "hold")


# ---------- 재조정 권고로 비워진 노드: infra로 내고 노드를 싣는다, 조치는 그대로 (GPU-219) ----------
def test_job_failure_on_a_rebalanced_node_is_published_as_infra_with_the_node(env):
    pipe, fake, _ = env
    found = pipe.enrich
    pipe.enrich = lambda s: replace(found(s), rebalanced=True, node="n5")
    assert pipe.handle(job_failed(), at(45)) == p.PUBLISHED
    payload = fake.sent[0]["payload"]
    assert (payload["category"], payload["suggested_action"], payload["node"], payload["source"]) == \
        ("infra", "restart_in_place", "n5", "pod")


# ── 스트래글러 (3.3절). T0 = 느려지기 시작한 시각, 알람은 3분 뒤부터 온다

def straggler(rank=3, ts=T0, generation=GEN):
    return {"status": "firing",
            "labels": {"alertname": "FailoverStraggler", "pipeline": "failover", "signal": "straggler", "cluster": "eks-a",
                       "node": f"node-{rank}", "job_id": JOB, "generation": str(generation), "rank": str(rank)},
            "annotations": {"event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"), "ratio": "1.60"}}


def progress(step, total_steps=10000, generation=GEN):
    return {**lifecycle_event("job.progress", generation), "payload": {"step": step, "total_steps": total_steps}}


@pytest.fixture
def slow_env(env):
    """step 시간이 1.0 → 1.6초로 느려진 작업. 남은 스텝은 테스트가 job.progress로 넣는다."""
    pipe, fake, life = env
    plain = pipe.enrich
    pipe.enrich = lambda s: replace(plain(s), gpu_uuid=GPU, step_seconds=(1.6, 1.0))
    return pipe, fake, life


def test_straggler_worth_moving_carries_evidence(slow_env):
    pipe, fake, life = slow_env
    life.apply(progress(5200), T0)                      # 남은 4,800 스텝 × 0.6초 = 손해 2,880초
    assert pipe.handle(straggler(), at(720)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (e["category"], e["suggested_action"], e["source"]) == ("straggler", "evacuate_preemptive", "straggler")
    assert e["straggler_evidence"] == {"duration_seconds": 720, "cause_node": "node-3", "estimated_gain_seconds": 2580}
    assert e["straggler_evidence"]["cause_node"] == e["node"]       # 스키마로 못 막는 조건 (fault-event.md 2절)
    assert (e["raw"]["metric"], e["raw"]["value"]) == ("train_rank_compute_seconds_ratio", 1.6)
    assert e["dedup_key"] == f"{GPU}|straggler|{int(T0.timestamp())}"
    assert (e["job_id"], e["generation"]) == (JOB, GEN)


def test_straggler_not_worth_moving_holds_with_evidence(slow_env):
    pipe, fake, life = slow_env
    life.apply(progress(9600), T0)                      # 남은 400 스텝 × 0.6초 = 손해 240초 < 600
    assert pipe.handle(straggler(), at(720)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (e["category"], e["suggested_action"], e["confidence"]) == ("straggler", "hold", 0.75)
    assert e["straggler_evidence"]["estimated_gain_seconds"] == -60


def test_straggler_is_published_once_per_job_generation_node(slow_env):
    pipe, fake, life = slow_env
    life.apply(progress(5200), T0)
    assert pipe.handle(straggler(), at(720)) == p.PUBLISHED
    life.apply(progress(9500), at(780))                 # 그 사이 남은 스텝이 줄어 다시 계산하면 hold가 된다
    assert pipe.handle(straggler(), at(780)) == p.DUPLICATE
    # 풀렸다가 다시 느려져도 같은 세대 · 노드면 1건. 10분이 지났어도 이제 옮길 만하지 않으면 다시 내지 않는다
    assert pipe.handle(straggler(ts=at(3600)), at(4400)) == p.DUPLICATE
    assert len(fake.sent) == 1
    plain = pipe.enrich
    pipe.enrich = lambda s: replace(plain(s), gpu_uuid=GPU[:-1] + "8")      # 다른 노드의 GPU
    assert pipe.handle(straggler(rank=2), at(780)) == p.PUBLISHED           # 다른 노드는 다른 사건
    assert len(fake.sent) == 2


def test_straggler_still_slow_is_published_again_after_10_minutes_up_to_twice(slow_env):
    """복구가 HOLD로 끝나 노드가 계속 느리면 다시 알린다 (12/03 주입 3회, GPU-296)."""
    pipe, fake, life = slow_env
    life.apply(progress(5200), T0)
    assert pipe.handle(straggler(), at(240)) == p.PUBLISHED
    assert pipe.handle(straggler(), at(780)) == p.DUPLICATE     # 낸 지 9분
    assert pipe.handle(straggler(), at(840)) == p.PUBLISHED     # 10분 → 다시 1
    assert pipe.handle(straggler(), at(900)) == p.DUPLICATE
    assert pipe.handle(straggler(), at(1440)) == p.PUBLISHED    # 다시 2
    assert pipe.handle(straggler(), at(2040)) == p.DUPLICATE    # 2번까지만
    assert pipe.handle(straggler(ts=at(3000)), at(3300)) == p.DUPLICATE     # 풀렸다가 다시 느려져도 같은 상한
    events = [m["payload"] for m in fake.sent]
    assert [m["type"] for m in fake.sent] == ["fault.detected"] * 3         # 재분류가 아니라 새 사건
    assert len({e["event_id"] for e in events}) == 3
    assert [e["dedup_key"] for e in events] == [f"{GPU}|straggler|{int(at(n).timestamp())}" for n in (0, 840, 1440)]
    assert events[1]["ts"] == at(840).isoformat().replace("+00:00", "Z")    # 다시 낸 사건의 ts = 다시 낸 시각
    # 지속 시간은 느려지기 시작한 때부터 그대로 센다
    assert [e["straggler_evidence"]["duration_seconds"] for e in events] == [240, 840, 1440]
    assert {e["suggested_action"] for e in events} == {"evacuate_preemptive"}


def test_straggler_published_as_hold_is_not_published_again(env):
    """조건 미달로 hold를 낸 사건은 나중에 옮길 만해져도 다시 내지 않는다 (처음부터 옮길 만했던 사건만)."""
    pipe, fake, life = env
    plain, steps = pipe.enrich, [(1.6, 1.0)]
    pipe.enrich = lambda s: replace(plain(s), gpu_uuid=GPU, step_seconds=steps[0])
    life.apply(progress(9600), T0)                      # 남은 400 스텝 × 0.6초 = 손해 240초 → hold
    assert pipe.handle(straggler(), at(240)) == p.PUBLISHED
    steps[0] = (5.0, 1.0)                               # 더 느려져 400 × 4초 = 1,600초 → 이제는 옮길 만하다
    assert pipe.handle(straggler(), at(840)) == p.DUPLICATE
    assert len(fake.sent) == 1


def test_straggler_is_not_published_again_for_an_old_generation(slow_env):
    pipe, fake, life = slow_env
    life.apply(progress(5200), T0)
    assert pipe.handle(straggler(), at(240)) == p.PUBLISHED
    life.apply(lifecycle_event("job.submitted", generation=GEN + 1), at(500))   # 이전됐다
    assert pipe.handle(straggler(), at(840)) == p.STALE
    assert len(fake.sent) == 1


def test_straggler_publish_again_count_survives_restart(slow_env):
    pipe, fake, life = slow_env
    life.apply(progress(5200), T0)
    pipe.handle(straggler(), at(240))
    pipe.handle(straggler(), at(840))
    fresh_fake = FakeProducer()
    fresh = p.Pipeline(Rules.load(), Publisher(fresh_fake, "abc1234"), pipe.enrich, life)
    for sent in fake.sent:
        fresh.restore(sent)
    assert fresh.handle(straggler(), at(1380)) == p.DUPLICATE   # 마지막으로 낸 지 9분
    assert fresh.handle(straggler(), at(1440)) == p.PUBLISHED   # 다시 2
    assert fresh.handle(straggler(), at(2100)) == p.DUPLICATE
    assert len(fresh_fake.sent) == 1


@pytest.mark.parametrize("steps, with_progress", [((1.6, 1.0), False), (None, True)])
def test_straggler_with_unknown_gain_holds_without_evidence(env, steps, with_progress):
    pipe, fake, life = env
    plain = pipe.enrich
    pipe.enrich = lambda s: replace(plain(s), step_seconds=steps)
    if with_progress:
        life.apply(progress(5200), T0)
    assert pipe.handle(straggler(), at(720)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (e["category"], e["suggested_action"]) == ("straggler", "hold")
    assert "straggler_evidence" not in e


def test_straggler_holds_when_lifecycle_unreadable(slow_env):
    pipe, fake, life = slow_env
    life.apply(progress(5200), T0)
    life.healthy = False
    assert pipe.handle(straggler(), at(720)) == p.PUBLISHED
    assert fake.sent[0]["payload"]["suggested_action"] == "hold"


def test_straggler_of_fenced_or_old_generation_is_dropped(slow_env):
    pipe, fake, life = slow_env
    life.apply(lifecycle_event("job.fenced"), T0)
    assert pipe.handle(straggler(), at(720)) == p.INTENDED
    life.apply(lifecycle_event("job.submitted", generation=GEN + 1), T0)
    assert pipe.handle(straggler(), at(720)) == p.INTENDED      # 펜싱이 먼저 걸린다
    assert pipe.handle(straggler(generation=GEN - 1), at(720)) == p.STALE
    assert fake.sent == []


def test_straggler_failed_publish_is_retried(slow_env):
    pipe, fake, life = slow_env
    life.apply(progress(5200), T0)
    fake.fail = True
    assert pipe.handle(straggler(), at(720)) == p.PUBLISH_FAILED
    fake.fail = False
    assert pipe.handle(straggler(), at(780)) == p.PUBLISHED


def test_straggler_is_remembered_after_restart(slow_env):
    pipe, fake, life = slow_env
    life.apply(progress(5200), T0)
    pipe.handle(straggler(), at(720))
    fresh = p.Pipeline(Rules.load(), Publisher(FakeProducer(), "abc1234"), pipe.enrich, life)
    fresh.restore(fake.sent[0])
    life.apply(progress(9500), at(760))                 # 다시 계산하면 hold로 뒤집히지만, 낸 것을 기억해 다시 내지 않는다
    assert fresh.handle(straggler(), at(780)) == p.DUPLICATE
    # 옮기기로 한 사건은 원인이다. 그 세대의 Pod 종료는 결과라 따로 내지 않는다
    assert fresh.handle(pod_exit(ts=at(800)), at(840)) == p.ABSORBED


def test_straggler_hold_without_a_computed_gain_is_judged_again(env):
    """Mimir가 잠깐 답하지 못해 낸 hold가 그 작업을 계속 막으면 안 된다."""
    pipe, fake, life = env
    plain, steps = pipe.enrich, [None]
    pipe.enrich = lambda s: replace(plain(s), gpu_uuid=GPU, step_seconds=steps[0])
    life.apply(progress(5200), T0)
    assert pipe.handle(straggler(), at(720)) == p.PUBLISHED             # step 시간을 못 구함 → hold
    assert pipe.handle(straggler(), at(780)) == p.DUPLICATE             # 여전히 모름 → 같은 hold는 다시 안 냄
    steps[0] = (1.6, 1.0)
    assert pipe.handle(straggler(), at(840)) == p.PUBLISHED             # 이제 계산됨 → 재분류
    assert [(m["type"], m["payload"]["suggested_action"]) for m in fake.sent] == [
        ("fault.held", "hold"), ("fault.reclassified", "evacuate_preemptive")]
    assert fake.sent[0]["payload"]["dedup_key"] == fake.sent[1]["payload"]["dedup_key"]
    steps[0] = None
    assert pipe.handle(straggler(), at(900)) == p.DUPLICATE             # 계산해 낸 뒤에는 고정
    assert len(fake.sent) == 2


# ---------- 노드가 죽는 중에 온 종료 신호: 노드 소실 사건을 기다렸다 거기에 묶는다 (GPU-220) ----------
def dying_pipe(not_ready):
    """not_ready = 가짜 Mimir 답(리스트 한 칸, 테스트가 바꾼다): 그 작업의 노드 중 Ready가 아닌 것. None = 조회 실패"""
    fake, life = FakeProducer(), Lifecycle()
    life.healthy = True
    enrich = lambda s: Context(az="us-east-2a", collector_healthy=True, job_id=None if s.signal == "node_lost" else JOB,
                               generation=None if s.signal == "node_lost" else GEN,
                               jobs=((JOB, GEN),) if s.signal == "node_lost" else None)
    pipe = p.Pipeline(Rules.load(), Publisher(fake, "abc1234"), enrich, life,
                      node_check=lambda cluster, job, gen: not_ready[0])
    return pipe, fake


def test_exits_while_node_is_dying_are_merged_into_the_node_lost_event():
    """11/26 노드 종료 시험: 노드 소실 알람이 종료 신호보다 늦게 온다. restart_in_place가 먼저 나가면 죽은 노드에 다시 제출된다."""
    pipe, fake = dying_pipe([("node-0",)])
    assert pipe.handle(pod_exit(ts=at(8)), at(25)) == p.DEFERRED
    assert pipe.handle(job_failed(ts=at(44)), at(55)) == p.DEFERRED
    pipe.flush(at(38))      # Pod 종료의 30초 대기가 끝남
    pipe.flush(at(74))      # 작업 실패의 30초 대기가 끝남
    assert fake.sent == [] and len(pipe.pending) == 2
    assert pipe.handle(job_failed(ts=at(44)), at(76)) == p.DEFERRED and len(pipe.pending) == 2     # 재전송
    assert pipe.handle(node_lost(), at(80)) == p.PUBLISHED
    (e,) = [m["payload"] for m in fake.sent]
    assert (e["category"], e["suggested_action"], e["node"], e["job_id"]) == ("infra", "isolate_migrate", "node-0", JOB)
    assert sorted(c["alert"] for c in e["correlated"]) == ["FailoverJobFailed", "TrainerExited"]
    assert pipe.pending == []
    pipe.flush(at(200))
    assert len(fake.sent) == 1


def test_late_exit_while_node_is_dying_also_waits():
    pipe, fake = dying_pipe([("node-0",)])
    assert pipe.handle(job_failed(), at(45)) == p.DEFERRED and len(pipe.pending) == 1
    assert pipe.handle(node_lost(), at(60)) == p.PUBLISHED
    assert [m["payload"]["suggested_action"] for m in fake.sent] == ["isolate_migrate"] and pipe.pending == []


def test_exit_is_held_when_node_lost_never_comes():
    """노드는 여전히 Ready가 아닌데 노드 사건이 없다. 다시 제출해도 같은 실패라 사람이 본다."""
    pipe, fake = dying_pipe([("node-0",)])
    pipe.handle(job_failed(), at(10))
    pipe.flush(at(30))
    pipe.flush(at(119))
    assert fake.sent == []
    pipe.flush(at(120))
    assert [(m["type"], m["payload"]["suggested_action"]) for m in fake.sent] == [("fault.held", "hold")]
    assert pipe.pending == []


def test_exit_is_judged_normally_when_the_node_comes_back():
    not_ready = [("node-0",)]
    pipe, fake = dying_pipe(not_ready)
    pipe.handle(job_failed(), at(10))
    pipe.flush(at(30))
    not_ready[0] = ()
    pipe.flush(at(120))
    assert [m["payload"]["suggested_action"] for m in fake.sent] == ["restart_in_place"]


@pytest.mark.parametrize("answer", [(), None])
def test_exit_is_not_delayed_when_nodes_are_ready_or_unknown(answer):
    """노드가 멀쩡하면(또는 조회가 실패하면) 지금까지처럼 30초 뒤에 판정한다."""
    pipe, fake = dying_pipe([answer])
    pipe.handle(job_failed(), at(10))
    pipe.flush(at(30))
    assert [m["payload"]["suggested_action"] for m in fake.sent] == ["restart_in_place"]


# --- trace (GPU-325): 발행한 사건만, 알람을 처음 받은 시각과 함께 넘긴다 ---

def traced(pipe):
    calls = []
    pipe.tracer = lambda event, alert, type_, received, waited: calls.append((event, alert, type_, received, waited))
    return calls


def test_trace_gets_first_arrival_of_a_waited_signal(env):
    pipe, fake, _ = env
    calls = traced(pipe)
    pipe.handle(pod_exit(), at(10))
    pipe.handle(pod_exit(), at(12))             # 재전송은 처음 받은 시각을 바꾸지 않는다
    assert calls == []                          # 기다리는 동안에는 낸 사건이 없다
    pipe.flush(at(30))
    ((event, alert, type_, received, waited),) = calls
    assert event == fake.sent[0]["payload"] and (alert, type_) == ("TrainerExited", fake.sent[0]["type"])
    assert (received, waited) == (at(10), True)


def test_trace_of_an_immediate_event_arrives_now(env):
    pipe, _, _ = env
    calls = traced(pipe)
    assert pipe.handle(xid(), at(20)) == p.PUBLISHED
    assert pipe.handle(xid(), at(21)) == p.DUPLICATE            # 중복은 trace가 없다
    ((_, alert, _, received, waited),) = calls
    assert (alert, received, waited) == ("GpuXid", at(20), False)


def test_trace_failure_does_not_change_the_outcome(env):
    pipe, fake, _ = env

    def boom(*_):
        raise RuntimeError("trace broke")

    pipe.tracer = boom
    assert pipe.handle(xid(), at(20)) == p.PUBLISHED and len(fake.sent) == 1
    assert pipe.trace_failed._value.get() == 1


# 스팟 회수 예고: 노드 소실과 같은 식으로 그 노드에서 돌던 작업의 사건 1건 (docs/classifier.md 2절)
def spot_notice(node="node-0", ts=T0):
    return {"status": "firing",
            "labels": {"alertname": "FailoverSpotNotice", "pipeline": "failover", "signal": "spot",
                       "cluster": "eks-a", "node": node},
            "annotations": {"event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ")}}


def test_spot_notice_is_evacuate_preemptive_for_the_job_on_the_node():
    pipe, fake, _ = node_pipe(((JOB, GEN),))
    assert pipe.handle(spot_notice(), at(30)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (e["source"], e["category"], e["suggested_action"], e["job_id"], e["generation"], e["node"]) == (
        "spot", "infra", "evacuate_preemptive", JOB, GEN, "node-0")
    assert pipe.handle(spot_notice(), at(90)) == p.DUPLICATE        # 예고가 있는 동안 Alertmanager가 다시 보낸다


def test_resent_spot_notice_does_not_downgrade_the_published_action_to_hold():
    """12/07 eks-c 실제 회수: 예고가 다시 왔을 때 노드는 이미 내려가는 중이라 수집 경로를 확인하지 못했고,
    그 hold가 재분류로 나가 진행 중이던 이전을 컨트롤러가 HOLD로 멈췄다."""
    pipe, fake, _ = node_pipe(((JOB, GEN),))
    assert pipe.handle(spot_notice(), at(30)) == p.PUBLISHED
    plain = pipe.enrich
    pipe.enrich = lambda s: replace(plain(s), collector_healthy=False)
    assert pipe.handle(spot_notice(), at(150)) == p.DUPLICATE
    assert [m["payload"]["suggested_action"] for m in fake.sent] == ["evacuate_preemptive"]


def test_spot_notice_on_a_node_without_job_publishes_nothing():
    """학습이 없는 노드(예비 · 빈 노드)의 예고. job_id 없이 내면 컨트롤러가 HOLD해 Slack이 울린다(12/01 실제 회수 4건)."""
    pipe, fake, _ = node_pipe(())
    assert pipe.handle(spot_notice(), at(30)) == p.NO_JOBS
    assert fake.sent == []


@pytest.mark.parametrize("jobs", [None, ((JOB, GEN), (OTHER, 1))])
def test_spot_notice_unknown_job_publishes_one_without_job(jobs):
    """조회 실패 · 작업이 여럿 → 버리지 않는다. job_id 없이 1건 → 컨트롤러 HOLD → 사람이 본다."""
    pipe, fake, _ = node_pipe(jobs)
    assert pipe.handle(spot_notice(), at(30)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (len(fake.sent), e["job_id"], e["suggested_action"]) == (1, None, "evacuate_preemptive")


def test_spot_notice_skips_fenced_and_stale_jobs():
    pipe, fake, life = node_pipe(((JOB, GEN),))
    life.apply(lifecycle_event("job.fenced"), at(5))
    assert pipe.handle(spot_notice(), at(30)) == p.INTENDED
    pipe, fake, life = node_pipe(((JOB, GEN),))
    life.apply(lifecycle_event("job.submitted", GEN + 1), at(5))
    assert pipe.handle(spot_notice(), at(30)) == p.STALE
    assert fake.sent == []


def test_spot_notices_of_one_job_on_several_nodes_publish_one_event():
    """12/10 eks-b 실제 회수: 한 작업의 노드 4대가 15초 사이에 예고 → 노드마다 사건 4건 →
    컨트롤러가 첫 건만 복구하고 3건은 HOLD `other`, 작업 실패는 후보가 4건이라 `ambiguous_job_failure` → Slack 4번.
    같은 작업 · 세대는 첫 노드의 사건 1건만 낸다. 첫 노드의 재전송은 그대로 중복 제거로 간다."""
    pipe, fake, _ = node_pipe(((JOB, GEN),))
    assert pipe.handle(spot_notice("node-0"), at(30)) == p.PUBLISHED
    for node in ("node-1", "node-2", "node-3"):
        assert pipe.handle(spot_notice(node, ts=at(10)), at(45)) == p.ABSORBED
    assert pipe.handle(spot_notice("node-0"), at(90)) == p.DUPLICATE
    assert [m["payload"]["node"] for m in fake.sent] == ["node-0"]


def test_spot_notice_of_the_next_generation_is_a_new_event():
    pipe, fake, _ = node_pipe(((JOB, GEN),))
    assert pipe.handle(spot_notice("node-0"), at(30)) == p.PUBLISHED
    pipe.enrich = lambda s: Context(az="us-east-2a", collector_healthy=True, jobs=((JOB, GEN + 1),))
    assert pipe.handle(spot_notice("node-5", ts=at(600)), at(630)) == p.PUBLISHED
    assert [(m["payload"]["node"], m["payload"]["generation"]) for m in fake.sent] == [
        ("node-0", GEN), ("node-5", GEN + 1)]


def test_restore_remembers_spot_event_so_other_nodes_stay_grouped():
    """대장이 바뀐 뒤에 온 같은 작업 · 세대의 다른 노드 예고도 새 사건으로 내지 않는다."""
    pipe, fake, life = node_pipe(((JOB, GEN),))
    pipe.handle(spot_notice("node-0"), at(30))
    fresh = p.Pipeline(pipe.rules, pipe.publisher, pipe.enrich, life)
    fresh.restore(fake.sent[0])
    assert fresh.handle(spot_notice("node-1", ts=at(10)), at(45)) == p.ABSORBED
    assert len(fake.sent) == 1


# --- 모델의 답으로 조치를 정한다 (ADR-45, GPU-191, docs/classifier.md 5.4절) ---

class FakeModel:
    """model.Recorder 자리. reply = 답(Answer) · ASKING(묻는 중) · None(못 받음)."""
    def __init__(self, reply=None):
        self.reply, self.started = reply, []

    def start(self, asked):
        self.started.append(asked)

    def answer(self, job_id, generation):
        return self.reply


def said(category, confidence=0.99, clue="exception", line="<TS> boom", raw_line="2026-12-04 boom"):
    from classifier import model
    cause = category in model.CAUSES
    return model.Answer(model.Asked("eks-a", JOB, GEN, T0), "m1", category, confidence, line if cause else None, 12,
                        clue, raw_line=raw_line if cause else None)


def modelled(env, reply):
    pipe, fake, _ = env
    pipe.model = FakeModel(reply)
    return pipe, fake


def applied(pipe, outcome):
    return pipe.model_applied.labels(outcome)._value.get()


def test_model_is_asked_when_the_exit_signal_arrives_not_after_publishing(env):
    pipe, fake = modelled(env, None)
    pipe.handle(pod_exit(), at(10))
    (a,) = pipe.model.started
    assert (a.cluster, a.job_id, a.generation, a.ts) == ("eks-a", JOB, GEN, T0) and fake.sent == []
    assert pipe.handle(xid(rank=1), at(40)) == p.PUBLISHED and len(pipe.model.started) == 1    # Xid는 판정 표가 정한다


@pytest.mark.parametrize("category, expected", [("app", ("app", "refuse")), ("infra", ("infra", "hold")),
                                                ("network", ("network", "restart_in_place"))])
def test_model_answer_decides_the_exit_event(env, category, expected):
    pipe, fake = modelled(env, said(category, 0.97))
    pipe.handle(pod_exit(), at(10))
    pipe.flush(at(30))
    e = fake.sent[0]["payload"]
    assert (e["category"], e["suggested_action"]) == expected and e["confidence"] == 0.97
    assert e["raw"]["log_line"] == "2026-12-04 boom"        # 모델이 고른 줄의 원본
    assert applied(pipe, "applied") == 1 and pipe.model_verdicts.labels("app", category, "exception")._value.get() == 1


@pytest.mark.parametrize("reply, outcome", [(said("none"), "unchanged"), (said("symptom"), "unchanged"),
                                             (said("app", clue="killed"), "unchanged"),      # 누가 죽였다 ↔ 코드 문제: 엇갈림
                                             (said("infra", clue="network"), "unchanged"),   # 통신 ↔ 플랫폼: 엇갈림
                                             (None, "failed")])
def test_unknown_or_conflicting_answer_restarts_as_before(env, reply, outcome):
    pipe, fake = modelled(env, reply)
    pipe.handle(pod_exit(), at(10))
    pipe.flush(at(30))
    e = fake.sent[0]["payload"]
    assert (e["category"], e["suggested_action"], e["confidence"]) == ("app", "restart_in_place", 0.6)
    assert applied(pipe, outcome) == 1 and applied(pipe, "applied") == 0


def test_network_clue_alone_marks_the_event_as_network(env):
    """통신 버리기는 로그에 원인 줄이 없어 모델은 모른다. 종료 코드 · 멈춘 시간(단서)으로만 안다. 조치는 재시작 그대로."""
    pipe, fake = modelled(env, said("none", 0.9, clue="network"))
    pipe.handle(pod_exit(code="134"), at(10))
    pipe.flush(at(30))
    e = fake.sent[0]["payload"]
    assert (e["category"], e["suggested_action"], e["confidence"]) == ("network", "restart_in_place", 0.6)


def test_waits_for_a_slow_answer_only_until_the_limit(env):
    from classifier import model
    pipe, fake = modelled(env, model.ASKING)
    pipe.handle(pod_exit(), at(25))                 # 받은 때 + 20초 = 45초까지 기다린다
    pipe.flush(at(30))
    pipe.flush(at(44))
    assert fake.sent == [] and len(pipe.pending) == 1
    pipe.model.reply = said("infra")                # 한도 안에 답이 왔다 → 바로 쓴다
    pipe.flush(at(44.5))
    assert fake.sent[0]["payload"]["suggested_action"] == "hold" and pipe.pending == []


def test_gives_up_on_a_slow_answer_and_restarts(env):
    from classifier import model
    pipe, fake = modelled(env, model.ASKING)
    pipe.handle(pod_exit(), at(25))
    pipe.flush(at(44))
    assert fake.sent == []
    pipe.flush(at(45))
    assert fake.sent[0]["payload"]["suggested_action"] == "restart_in_place" and applied(pipe, "late") == 1


def test_a_late_signal_also_waits_for_the_answer(env):
    """신호 시각 + 30초가 지나 도착한 신호는 바로 판정했다. 모델이 답하는 중이면 한도까지 기다린다."""
    from classifier import model
    pipe, fake = modelled(env, model.ASKING)
    assert pipe.handle(pod_exit(), at(50)) == p.DEFERRED and fake.sent == []
    pipe.model.reply = said("app")
    pipe.flush(at(53))
    assert fake.sent[0]["payload"]["suggested_action"] == "refuse"


def test_no_waiting_when_the_answer_is_ready_or_failed(env):
    pipe, fake = modelled(env, None)                # 못 받았다(모델 서버가 죽음) → 기다리지 않는다
    pipe.handle(pod_exit(), at(25))
    pipe.flush(at(30))
    assert len(fake.sent) == 1


def test_rule_verdicts_are_not_overridden_by_the_model(env):
    """표가 원인을 정한 것(메모리 부족 → refuse)과 확인하지 못해 낮춘 hold는 모델이 뭐라 해도 그대로다."""
    pipe, fake = modelled(env, said("infra"))
    plain = pipe.enrich
    pipe.enrich = lambda s: replace(plain(s), oom=True, log_line="CUDA out of memory")
    pipe.handle(pod_exit(), at(10))
    pipe.flush(at(30))
    e = fake.sent[0]["payload"]
    assert (e["category"], e["suggested_action"], e["raw"]["log_line"]) == ("app", "refuse", "CUDA out of memory")

    pipe, fake, life = env[0], env[1], env[2]
    life.healthy = False                            # job.lifecycle을 못 읽는다 → hold. 모델의 refuse로 바뀌지 않는다
    pipe.model = FakeModel(said("app"))
    pipe.handle(pod_exit(rank=1, generation=GEN + 1), at(10))
    pipe.flush(at(30))
    e = fake.sent[-1]["payload"]
    assert (e["category"], e["suggested_action"]) == ("app", "hold")


@pytest.mark.parametrize("category", ["app", "infra", "network"])
def test_other_signals_of_the_same_generation_join_the_model_verdict(env, category):
    """랭크마다 종료 신호가 오고 작업 실패 신호도 온다. 모델이 정한 사건은 hold여도 한 건만 나간다."""
    pipe, fake = modelled(env, said(category))
    pipe.handle(pod_exit(rank=0), at(10))
    pipe.handle(pod_exit(rank=1), at(11))
    pipe.flush(at(31))
    assert pipe.handle(job_failed(), at(40)) == p.ABSORBED
    assert len(fake.sent) == 1


def test_a_generation_already_restarted_is_not_flipped_by_a_late_answer(env):
    from classifier import model
    pipe, fake = modelled(env, model.ASKING)
    pipe.handle(pod_exit(rank=0), at(5))
    pipe.flush(at(30))                              # 한도(25초)가 지나 표대로 재시작으로 나갔다
    pipe.model.reply = said("app")                  # 그 뒤에 답이 왔다
    pipe.handle(pod_exit(rank=1), at(31))
    pipe.flush(at(32))
    assert [m["payload"]["suggested_action"] for m in fake.sent] == ["restart_in_place"]


def test_model_hook_failure_does_not_change_the_outcome(env):
    pipe, fake, _ = env

    class Broken(FakeModel):
        def start(self, asked):
            raise RuntimeError("model hook broke")

    pipe.model = Broken()
    pipe.handle(pod_exit(), at(10))
    pipe.flush(at(30))
    assert len(fake.sent) == 1 and pipe.model_failed._value.get() == 1


# ---------- HOLD 증거 재조회가 다시 찾은 실패를 낸다 (GPU-365) ----------
def refound(ts=T0, **ctx):
    from classifier.signals import Signal
    s = Signal(signal="job_failed", source="pod", alert="HoldRecheck", cluster="eks-a", ts=ts, job_id=JOB, generation=GEN,
               log_line="hold recheck")
    return s, Context(**{**dict(az="us-east-2a", collector_healthy=True, job_id=JOB, generation=GEN, node="node-1"), **ctx})


RECHECK = ("0132e2d2-bb81-4222-8f8a-9a4060904c5d", "fault-example-01")      # (요청 ID, 원본 사건 ID)


def test_republish_sends_a_new_event_even_when_the_same_failure_was_already_published(env):
    pipe, fake, _ = env
    assert pipe.handle(job_failed(), at(31)) == p.PUBLISHED
    first = fake.sent[0]["payload"]
    assert pipe.handle(job_failed(), at(60)) == p.DUPLICATE            # 알람 재전송은 걸러진다

    outcome, event_id = pipe.republish(*refound(), at(3600), RECHECK)
    assert outcome == p.PUBLISHED and len(fake.sent) == 2
    again = fake.sent[1]
    assert again["type"] == "fault.detected" and again["payload"]["event_id"] == event_id != first["event_id"]
    assert again["payload"]["dedup_key"] == first["dedup_key"]         # 같은 실패다. 측정 뷰가 한 건으로 센다
    assert (again["payload"]["node"], again["payload"]["suggested_action"]) == ("node-1", "restart_in_place")
    # 어느 요청의 답인지 사건에 남는다. 알람으로 낸 사건에는 없다
    assert (again["payload"]["recheck_request_id"], again["payload"]["source_event_id"]) == RECHECK
    assert "recheck_request_id" not in first and "source_event_id" not in first


def test_republish_uses_the_same_rules_as_an_alert(env):
    pipe, fake, _ = env
    assert pipe.republish(*refound(oom=True), at(3600), RECHECK)[0] == p.PUBLISHED
    assert (fake.sent[0]["payload"]["category"], fake.sent[0]["payload"]["suggested_action"]) == ("app", "refuse")


def test_republish_does_not_send_a_hold(env):
    """그때 수집 경로가 죽어 있었으면 확인하지 못한 것이다. hold 사건을 또 보내도 HOLD는 그대로다."""
    pipe, fake, _ = env
    assert pipe.republish(*refound(collector_healthy=False), at(3600), RECHECK) == ("hold", None)
    assert fake.sent == []


def test_republish_reports_a_failed_delivery_and_remembers_nothing(env):
    pipe, fake, _ = env
    fake.fail = True
    assert pipe.republish(*refound(), at(3600), RECHECK) == (p.PUBLISH_FAILED, None)
    fake.fail = False
    assert pipe.handle(job_failed(), at(3601)) == p.PUBLISHED          # 기억하지 않았으니 알람은 그대로 나간다


def test_republished_exit_is_remembered_like_any_exit(env):
    pipe, _, _ = env
    pipe.republish(*refound(), at(3600), RECHECK)
    assert pipe.handle(pod_exit(ts=at(3590)), at(3640)) == p.ABSORBED  # 같은 작업 · 세대의 다른 종료 신호는 같은 일이다


# --- 사이트 신호의 원인 구분 (GPU-220, docs/fault-event.md 2.2절) ---

def site_readings(up=2, running=5, age=20, now=150):
    return {"observed_at": at(now), "vpn_tunnels_up": up, "vpn_tunnels_total": 2, "instances_running": running,
            "instances_impaired": 0, "aws_observed_at": None if age is None else at(now).timestamp() - age}


def evidence_pipe(jobs=((JOB, GEN),)):
    """box["site"]를 바꿔 가며 알람을 다시 넣는다(재전송마다 근거를 다시 읽는 것을 흉내 낸다)."""
    fake, life, box = FakeProducer(), Lifecycle(), {"site": None}
    life.healthy = True
    pipe = p.Pipeline(Rules.load(), Publisher(fake, "abc1234"),
                      lambda s: Context(az="unknown", collector_healthy=False, jobs=jobs, site=box["site"]), life)
    return pipe, fake, box


def test_site_without_readings_is_unchanged():
    pipe, fake, _ = evidence_pipe()
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert "site_evidence" not in e and (e["category"], e["suggested_action"]) == ("site", "fence_evacuate")
    assert pipe.sites == {}


def test_site_vpn_down_is_hold_with_evidence():
    pipe, fake, box = evidence_pipe(((JOB, GEN), (OTHER, 1)))
    box["site"] = site_readings(up=0)
    assert pipe.handle(site(), at(150)) == p.PUBLISHED          # 스키마 검증을 통과해야 PUBLISHED다
    payloads = [m["payload"] for m in fake.sent]
    assert [(e["job_id"], e["category"], e["suggested_action"], e["confidence"]) for e in payloads] == [
        (JOB, "network", "hold", 0.8), (OTHER, "network", "hold", 0.8)]
    assert payloads[0]["site_evidence"] == {
        "state": "down", "cause": "management_path", "observed_at": "2026-11-18T14:04:41Z", "vpn_tunnels_up": 0,
        "vpn_tunnels_total": 2, "instances_running": 5, "instances_impaired": 0, "aws_observed_at": "2026-11-18T14:04:21Z"}
    assert pipe.sites[("eks-a", JOB, GEN)] == (payloads[0]["event_id"], T0, "management_path")


def test_site_eks_down_evacuates_and_undetermined_holds():
    """원인을 모르면(애매하거나 근거가 낡음) 대피를 시작하지 않는다."""
    for readings, cause, action, confidence in ((site_readings(running=0), "eks", "fence_evacuate", 0.9),
                                                (site_readings(), "undetermined", "hold", 0.5),
                                                (site_readings(up=0, age=90), "undetermined", "hold", 0.5)):
        pipe, fake, box = evidence_pipe()
        box["site"] = readings
        assert pipe.handle(site(), at(150)) == p.PUBLISHED
        e = fake.sent[0]["payload"]
        assert (e["category"], e["suggested_action"], e["confidence"], e["site_evidence"]["cause"]) == (
            "site", action, confidence, cause)


def test_site_undetermined_hold_escalates_when_cause_is_known():
    """AWS에 늦게 반영돼 처음에는 원인을 몰랐다(hold). 알람이 울리는 동안 EKS 장애로 확인되면 fence_evacuate가 나간다."""
    pipe, fake, box = evidence_pipe()
    box["site"] = site_readings()
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    box["site"] = site_readings(running=0, now=210)
    assert pipe.handle(site(), at(210)) == p.PUBLISHED
    assert [(m["payload"]["suggested_action"], m["payload"]["site_evidence"]["cause"]) for m in fake.sent] == [
        ("hold", "undetermined"), ("fence_evacuate", "eks")]


def test_site_lookup_failure_also_carries_evidence():
    pipe, fake, box = evidence_pipe(jobs=None)
    box["site"] = site_readings(up=0)
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    e = fake.sent[0]["payload"]
    assert (e["job_id"], e["suggested_action"], e["site_evidence"]["cause"]) == (None, "hold", "management_path")


def test_site_hold_escalates_when_instances_die():
    """VPN 단절로 hold를 낸 뒤, 알람이 울리는 동안 인스턴스가 죽으면 같은 키의 재판정으로 fence_evacuate가 나간다."""
    pipe, fake, box = evidence_pipe()
    box["site"] = site_readings(up=0)
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    assert pipe.handle(site(), at(210)) == p.DUPLICATE          # 근거가 그대로면 재전송은 중복
    box["site"] = site_readings(up=2, running=0, now=270)
    assert pipe.handle(site(), at(270)) == p.PUBLISHED
    first, second = (m["payload"] for m in fake.sent)
    assert (second["suggested_action"], second["site_evidence"]["cause"]) == ("fence_evacuate", "eks")
    assert second["dedup_key"] == first["dedup_key"] and second["event_id"] != first["event_id"]


def test_site_stale_evidence_does_not_overturn_hold():
    """hold를 낸 뒤 AWS 조회가 끊겨 원인을 못 정하게 됐다. 「모르겠다」도 hold라 다시 내지 않는다."""
    pipe, fake, box = evidence_pipe()
    box["site"] = site_readings(up=0)
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    box["site"] = site_readings(up=0, age=200, now=270)
    assert pipe.handle(site(), at(270)) == p.DUPLICATE
    assert len(fake.sent) == 1


def test_site_evacuate_is_not_overturned_by_later_hold():
    """EKS 장애로 fence_evacuate를 낸 뒤 근거가 바뀌거나 낡아도, 뒤늦은 hold는 내지 않는다(중복 제거의 기존 규칙)."""
    for later in (site_readings(up=0, now=210), site_readings(up=0, age=200, now=210)):
        pipe, fake, box = evidence_pipe()
        box["site"] = site_readings(running=0)
        assert pipe.handle(site(), at(150)) == p.PUBLISHED
        box["site"] = later
        assert pipe.handle(site(), at(210)) == p.DUPLICATE
        assert [m["payload"]["suggested_action"] for m in fake.sent] == ["fence_evacuate"]


# --- 사이트 정상화 (GPU-220) ---

def recovered(ts):
    return {"status": "firing",
            "labels": {"alertname": "FailoverSiteRecovered", "pipeline": "failover", "signal": "site_recovered", "cluster": "eks-a"},
            "annotations": {"event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ")}}


def down_then_back(jobs=((JOB, GEN), (OTHER, 1)), running=((JOB, GEN),), down=None):
    """VPN 단절로 hold를 낸 뒤 지표가 돌아온 상태의 파이프라인. running = 돌아온 뒤 그 클러스터에서 도는 작업.
    down = 끊겼을 때 읽은 근거(기본은 터널 0개 = VPN 단절)."""
    fake, life, box = FakeProducer(), Lifecycle(), {"site": down or site_readings(up=0), "jobs": jobs}
    life.healthy = True
    pipe = p.Pipeline(Rules.load(), Publisher(fake, "abc1234"),
                      lambda s: Context(az="unknown", collector_healthy=s.signal != "site", jobs=box["jobs"], site=box["site"]), life)
    assert pipe.handle(site(), at(150)) == (p.PUBLISHED if jobs else p.NO_JOBS)
    box.update(site=site_readings(up=2, now=600), jobs=running)
    return pipe, fake, life, box


def test_site_recovered_is_one_event_per_down_event():
    pipe, fake, _, _ = down_then_back()
    downs = [m["payload"] for m in fake.sent]
    assert pipe.handle(recovered(at(570)), at(600)) == p.PUBLISHED
    backs = [m["payload"] for m in fake.sent[2:]]
    assert [(e["job_id"], e["generation"], e["category"], e["suggested_action"], e["collector_healthy"]) for e in backs] == [
        (JOB, GEN, "site", "none", True), (OTHER, 1, "site", "none", True)]
    assert [e["site_evidence"]["recovers_event_id"] for e in backs] == [e["event_id"] for e in downs]
    assert backs[0]["site_evidence"] == {
        "state": "recovered", "observed_at": "2026-11-18T14:12:11Z", "vpn_tunnels_up": 2, "vpn_tunnels_total": 2,
        "instances_running": 5, "instances_impaired": 0, "aws_observed_at": "2026-11-18T14:11:51Z",
        "recovers_event_id": downs[0]["event_id"], "job_running": True}
    assert backs[1]["site_evidence"]["job_running"] is False        # 돌아와 보니 그 작업의 Pod가 없다
    assert backs[0]["dedup_key"] == f"eks-a/{JOB}|site_recovered|{int(at(570).timestamp())}" != downs[0]["dedup_key"]
    assert pipe.sites == {}
    assert pipe.handle(recovered(at(630)), at(660)) == p.NO_JOBS    # 알람은 10분 울리지만 한 번만 낸다
    assert len(fake.sent) == 4


def test_site_recovered_without_down_event_publishes_nothing():
    pipe, fake, _ = evidence_pipe()
    pipe_box = site_readings()
    pipe.enrich = lambda s: Context(az="unknown", collector_healthy=True, jobs=(), site=pipe_box)
    assert pipe.handle(recovered(at(570)), at(600)) == p.NO_JOBS    # 일부러 끈 EKS를 다시 켠 경우 등
    pipe.enrich = lambda s: Context(az="unknown", collector_healthy=True, jobs=(), site=None)
    assert pipe.handle(recovered(at(570)), at(600)) == p.NO_JOBS    # SITE_EVIDENCE 꺼짐
    assert fake.sent == []


def test_site_recovered_skips_moved_and_cancelled_jobs():
    pipe, fake, life, _ = down_then_back()
    life.apply(lifecycle_event("job.resumed", GEN + 1), at(300))                    # JOB은 새 세대로 옮겨졌다
    life.apply({**lifecycle_event("job.cancelled", 1), "job_id": OTHER}, at(300))   # OTHER는 사용자가 중단했다
    assert pipe.handle(recovered(at(570)), at(600)) == p.NO_JOBS
    assert (len(fake.sent), pipe.sites) == (2, {})


def test_site_recovered_after_vpn_hold_is_sent_to_fenced_job():
    """VPN 단절로 낸 hold는 그 세대가 펜싱으로 멈췄어도(job.fenced) 정상화를 낸다. 컨트롤러가 VPN 단절 때 세대를 올려
    학습을 멈추고 정상화를 받아 다시 시작하므로, 멈췄다고 빼면 재개 신호가 사라진다."""
    pipe, fake, life, _ = down_then_back(jobs=((JOB, GEN),), running=())
    down = fake.sent[0]["payload"]
    assert down["site_evidence"]["cause"] == "management_path"
    life.apply(lifecycle_event("job.fenced", GEN), at(300))
    assert pipe.handle(recovered(at(570)), at(600)) == p.PUBLISHED
    back = fake.sent[1]["payload"]
    assert (back["job_id"], back["generation"], back["suggested_action"]) == (JOB, GEN, "none")
    assert (back["site_evidence"]["recovers_event_id"], back["site_evidence"]["job_running"]) == (down["event_id"], False)
    assert pipe.sites == {}


def test_site_recovered_after_eks_failure_skips_fenced_job():
    pipe, fake, life, _ = down_then_back(jobs=((JOB, GEN),), down=site_readings(running=0))   # 터널은 살아 있고 인스턴스가 없다 = 대피를 낸 장애
    assert fake.sent[0]["payload"]["site_evidence"]["cause"] == "eks"
    life.apply(lifecycle_event("job.fenced", GEN), at(300))                         # 대피하며 옛 세대를 펜싱했다
    assert pipe.handle(recovered(at(570)), at(600)) == p.NO_JOBS
    assert (len(fake.sent), pipe.sites) == (1, {})


def test_site_recovered_other_cluster_is_untouched():
    pipe, fake, _, _ = down_then_back()
    other = recovered(at(570))
    other["labels"]["cluster"] = "eks-b"
    assert pipe.handle(other, at(600)) == p.NO_JOBS
    assert len(fake.sent) == 2 and len(pipe.sites) == 2


def test_site_recovered_job_running_unknown_when_lookup_fails():
    pipe, fake, _, box = down_then_back(jobs=((JOB, GEN),))
    box["jobs"] = None
    assert pipe.handle(recovered(at(570)), at(600)) == p.PUBLISHED
    assert fake.sent[-1]["payload"]["site_evidence"]["job_running"] is None


def test_site_recovered_retries_what_failed_to_publish():
    pipe, fake, _, _ = down_then_back(jobs=((JOB, GEN),))
    fake.fail = True
    assert pipe.handle(recovered(at(570)), at(600)) == p.PUBLISH_FAILED
    fake.fail = False
    assert pipe.handle(recovered(at(585)), at(660)) == p.PUBLISHED          # 재전송 때 다시 낸다
    assert len(fake.sent) == 2 and pipe.sites == {}


def test_site_recovered_after_vpn_hold_waits_for_aws_tunnel_up():
    """12/11 실측: 지표는 14:01:50에 돌아왔는데 AWS는 14:03:14에야 터널 UP(약 80초 늦음). 터널 0을 실은 정상화는
    컨트롤러가 vpn_recovery_evidence_invalid로 버린다 → VPN 단절로 낸 hold는 AWS가 터널 UP을 보일 때까지 기억해 두고 재전송 때 낸다."""
    pipe, fake, _, box = down_then_back(jobs=((JOB, GEN),))
    box["site"] = site_readings(up=0, now=600)
    assert pipe.handle(recovered(at(570)), at(600)) == p.DEFERRED
    box["site"] = site_readings(up=2, age=200, now=660)                      # 근거가 낡았으면 판단 못 함 → 기다린다
    assert pipe.handle(recovered(at(570)), at(660)) == p.DEFERRED
    assert len(fake.sent) == 1 and set(pipe.sites) == {("eks-a", JOB, GEN)}
    box["site"] = site_readings(up=2, now=720)
    assert pipe.handle(recovered(at(570)), at(720)) == p.PUBLISHED
    assert fake.sent[-1]["payload"]["site_evidence"]["vpn_tunnels_up"] == 2 and pipe.sites == {}


def test_site_down_again_right_after_recovery_is_published():
    """12/11 실측: 정상화(event_ts 14:01:50) 직후 터널이 다시 끊겨 새 끊김 알람의 event_ts가 14:02:35(45초 차).
    정상화와 끊김이 같은 키(대상|site|시각)를 써서 새 hold가 ±45초 창의 중복으로 걸러졌고, 기억에도 안 남아 정상화도 못 냈다.
    → 정상화는 코드를 site_recovered로 따로 둔다."""
    pipe, fake, _, box = down_then_back(jobs=((JOB, GEN),))
    assert pipe.handle(recovered(at(570)), at(600)) == p.PUBLISHED
    box["site"] = site_readings(up=0, now=660)
    assert pipe.handle(site(at(615)), at(660)) == p.PUBLISHED
    again = fake.sent[-1]["payload"]
    assert (again["suggested_action"], again["site_evidence"]["cause"]) == ("hold", "management_path")
    assert set(pipe.sites) == {("eks-a", JOB, GEN)}                         # 다시 붙으면 이 사건의 정상화가 나간다


def test_site_recovered_soon_after_down_does_not_take_its_key():
    """끊김 뒤 45초 안에 정상화가 오면, 같은 키를 쓰던 때는 정상화가 끊김의 키를 이어받았다(재판정으로 보임)."""
    pipe, fake, _, box = down_then_back(jobs=((JOB, GEN),))
    down = fake.sent[0]["payload"]
    box["site"] = site_readings(up=2, now=200)
    assert pipe.handle(recovered(at(30)), at(200)) == p.PUBLISHED
    back = fake.sent[-1]["payload"]
    assert back["dedup_key"] == f"eks-a/{JOB}|site_recovered|{int(at(30).timestamp())}" != down["dedup_key"]


def test_site_down_with_moved_event_ts_keeps_the_first_event():
    """12/11 15:00 실측: 터널이 붙으며 Agent가 밀린 표본을 채우는 동안 알람이 계속 울리고 event_ts(마지막 표본 시각)만
    14:48:20 → 14:57:05로 밀렸다. 새 키라 같은 단절의 hold가 또 나가 기억을 덮어썼고, 정상화가 둘째 것만 닫아 첫 HOLD가 남았다.
    → 아직 정상화하지 않은 같은 원인의 끊김이 있으면 다시 내지 않는다."""
    pipe, fake, box = evidence_pipe()
    box["site"] = site_readings(up=0)
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    first = fake.sent[0]["payload"]
    box["site"] = site_readings(up=0, now=700)
    assert pipe.handle(site(at(525)), at(700)) == p.DUPLICATE
    assert len(fake.sent) == 1 and pipe.sites[("eks-a", JOB, GEN)][0] == first["event_id"]


def test_site_down_with_moved_event_ts_still_escalates_to_evacuate():
    """같은 단절이라도 원인이 바뀌면(VPN 단절 중 인스턴스도 죽음) 대피는 낸다."""
    pipe, fake, box = evidence_pipe()
    box["site"] = site_readings(up=0)
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    box["site"] = site_readings(up=2, running=0, now=700)
    assert pipe.handle(site(at(525)), at(700)) == p.PUBLISHED
    assert [m["payload"]["suggested_action"] for m in fake.sent] == ["hold", "fence_evacuate"]


def test_site_eks_hold_while_lifecycle_unknown_still_escalates_with_moved_event_ts():
    """EKS 장애인데 처음엔 job.lifecycle을 못 읽어 hold로 냈다. 원인은 그대로(eks)여도 읽게 되면 대피를 내야 한다(보안 검토 지적).
    다시 내지 않는 것은 늘 hold인 VPN 단절만이다."""
    pipe, fake, box = evidence_pipe()
    pipe.lifecycle.healthy = False
    box["site"] = site_readings(running=0)
    assert pipe.handle(site(), at(150)) == p.PUBLISHED
    pipe.lifecycle.healthy = True
    box["site"] = site_readings(running=0, now=700)
    assert pipe.handle(site(at(525)), at(700)) == p.PUBLISHED
    assert [m["payload"]["suggested_action"] for m in fake.sent] == ["hold", "fence_evacuate"]


def test_site_recovered_after_eks_failure_does_not_wait_for_tunnel():
    """EKS 장애(터널은 살아 있었다)로 낸 사건의 정상화는 터널 값을 기다리지 않는다(컨트롤러가 터널 값을 보는 것은 VPN 단절뿐)."""
    pipe, fake, _, box = down_then_back(jobs=((JOB, GEN),), down=site_readings(running=0))
    box["site"] = site_readings(up=0, now=600)
    assert pipe.handle(recovered(at(570)), at(600)) == p.PUBLISHED


def test_site_memory_survives_restart():
    """재시작한 분류기가 gpu.fault에서 끊김 사건을 되살려 정상화를 낸다. 이미 정상화까지 나간 사건은 되살리지 않는다."""
    pipe, fake, _, box = down_then_back()
    envelopes = list(fake.sent)
    fresh, fake2, _, box2 = down_then_back(jobs=())                         # 끊김 사건을 낸 적 없는 새 파이프라인
    assert fresh.sites == {}
    for env in envelopes:
        fresh.restore(env)
    assert set(fresh.sites) == {("eks-a", JOB, GEN), ("eks-a", OTHER, 1)}
    assert fresh.handle(recovered(at(570)), at(600)) == p.PUBLISHED
    assert [m["payload"]["site_evidence"]["recovers_event_id"] for m in fake2.sent] == [e["payload"]["event_id"] for e in envelopes]

    assert pipe.handle(recovered(at(570)), at(600)) == p.PUBLISHED          # 원래 파이프라인이 정상화까지 냈다
    third, _, _, _ = down_then_back(jobs=())
    for env in fake.sent:
        third.restore(env)
    assert third.sites == {}


# --- VPN 상태 재확인으로 내는 정상화 (GPU-220) ---

def vpn_recheck_signal(t):
    from classifier.signals import Signal
    return Signal(signal="site_recovered", source="site", alert="VpnRecheck", cluster="eks-a", ts=at(t))


def test_recover_site_publishes_again_for_the_requested_origin():
    pipe, fake, _, _ = down_then_back(jobs=((JOB, GEN),))
    assert pipe.handle(recovered(at(570)), at(600)) == p.PUBLISHED      # 자동 정상화는 이미 나갔다
    down, auto = (m["payload"] for m in fake.sent)
    ctx = Context(az="unknown", collector_healthy=True, jobs=((JOB, GEN),), site=site_readings(up=2, now=660))
    outcome, event_id = pipe.recover_site(vpn_recheck_signal(660), ctx, at(660), ("vpn-req-1", down["event_id"]), JOB, GEN)
    assert outcome == p.PUBLISHED and len(fake.sent) == 3
    e = fake.sent[2]["payload"]
    assert e["event_id"] == event_id != auto["event_id"]
    assert (e["job_id"], e["generation"], e["source"], e["category"], e["suggested_action"], e["collector_healthy"]) == (
        JOB, GEN, "site", "site", "none", True)
    assert e["site_evidence"]["recovers_event_id"] == down["event_id"] and e["site_evidence"]["state"] == "recovered"
    assert e["site_evidence"]["job_running"] is True and "cause" not in e["site_evidence"]
    assert (e["recheck_request_id"], e["source_event_id"]) == ("vpn-req-1", down["event_id"])


def test_recover_site_without_memory_of_the_origin():
    """재시작 · 1시간 넘은 단절로 원본을 잊었어도 요청이 가리킨 원본으로 낸다. 멈춘 실행이면 job_running false."""
    pipe, fake, _ = evidence_pipe()
    ctx = Context(az="unknown", collector_healthy=True, jobs=(), site=site_readings(up=2, now=660))
    outcome, _ = pipe.recover_site(vpn_recheck_signal(660), ctx, at(660), ("vpn-req-2", "0123456789abcdef0123456789abcdef"), JOB, GEN)
    e = fake.sent[0]["payload"]
    assert outcome == p.PUBLISHED
    assert (e["job_id"], e["site_evidence"]["recovers_event_id"], e["site_evidence"]["job_running"]) == (
        JOB, "0123456789abcdef0123456789abcdef", False)
