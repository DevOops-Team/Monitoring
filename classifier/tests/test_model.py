"""모델 기록 (ADR-45, GPU-191): 종료 사건의 로그 끝부분을 모델에 보내고 답을 기록만 한다."""
import threading
from datetime import datetime, timedelta, timezone

from classifier import model

T0 = datetime(2026, 12, 4, 9, 0, 0, tzinfo=timezone.utc)
ASKED = model.Asked("e1", "eks-a", "8390e869", 2, T0, "app", "restart_in_place")


def recorder(tail, ask, maxsize=100):
    answers, failures = [], []
    r = model.Recorder(tail, ask, answers.append, lambda reason, asked: failures.append((reason, asked)), maxsize)
    return r, answers, failures


def test_pick_takes_the_most_confident_line_that_is_not_ordinary():
    lines = ["step 10", "Connection refused", "AccessDenied"]
    assert model.pick(lines, [("none", 0.99), ("network", 0.7), ("infra", 0.9)]) == ("infra", 0.9, "AccessDenied")


def test_pick_says_none_when_every_line_is_ordinary():
    assert model.pick(["a", "b"], [("none", 0.8), ("none", 0.95)]) == ("none", 0.95, None)


def test_judge_reads_the_whole_job_and_sends_normalized_distinct_lines():
    seen = {}

    def tail(query, start, end, limit):
        seen.update(query=query, start=start, end=end, limit=limit)
        return ["2026-12-04T09:00:01Z step 10", "2026-12-04T09:00:02Z step 10", "", "init.download_failed (403) Forbidden"]

    def ask(lines):
        seen["lines"] = lines
        return "m1", [("none", 0.9), ("infra", 0.98)]

    r, answers, failures = recorder(tail, ask)
    r.judge(ASKED)
    # 컨테이너를 가리지 않고 그 작업 · 세대의 Pod 전부를 본다
    assert seen["query"] == ('{k8s_cluster_name="eks-a", k8s_namespace_name="training",'
                             ' k8s_pod_name=~"job\\\\-8390e869\\\\-g0002\\\\-.+"}')
    assert (seen["start"], seen["end"]) == (T0 - timedelta(minutes=10), T0 + timedelta(minutes=1))
    assert seen["lines"] == ["<TS> step <SEQ>", "init.download_failed (403) Forbidden"]     # 시각만 다른 줄은 한 번만
    assert answers == [model.Answer(ASKED, "m1", "infra", 0.98, "init.download_failed (403) Forbidden", 2)]
    assert failures == []


def test_judge_without_lines_does_not_ask():
    r, answers, failures = recorder(lambda *a: [], lambda lines: (_ for _ in ()).throw(AssertionError("물어봄")))
    r.judge(ASKED)
    assert answers == [] and failures == [("no_lines", ASKED)]


def test_a_failed_request_is_reported_and_the_thread_keeps_going():
    done = threading.Event()
    calls = []

    def ask(lines):
        calls.append(lines)
        if len(calls) == 1:
            raise TimeoutError("model down")
        done.set()
        return "m1", [("none", 0.9)]

    r, answers, failures = recorder(lambda *a: ["x"], ask)
    r.submit(ASKED)
    r.submit(ASKED)
    assert done.wait(2)
    r.queue.join()
    assert [reason for reason, _ in failures] == ["TimeoutError('model down')"] and len(answers) == 1


def test_full_queue_drops_without_waiting():
    gate = threading.Event()
    r, _, failures = recorder(lambda *a: gate.wait() or [], lambda lines: ("m", []), maxsize=1)
    for _ in range(4):      # 하나는 처리 중, 하나는 큐, 나머지는 버린다
        r.submit(ASKED)
    assert ("queue_full", ASKED) in failures
    gate.set()


def test_an_answer_outside_the_known_classes_is_a_failure():
    """모델의 category는 지표 라벨이 된다. 모르는 값 · 개수가 안 맞는 응답은 기록하지 않는다."""
    r, answers, failures = recorder(lambda *a: ["x"], lambda lines: ("m1", [("whatever", 0.9)]))
    r.submit(ASKED)
    r.queue.join()
    assert answers == [] and "약속과 다르다" in failures[0][0]


def test_recorded_line_is_cut():
    r, answers, _ = recorder(lambda *a: ["E" * 1000], lambda lines: ("m1", [("app", 0.9)]))
    r.judge(ASKED)
    assert len(answers[0].line) == model.LINE_CHARS


def test_pick_ignores_symptom_lines_and_unsure_answers():
    """증상 줄과 확신이 낮은 답은 원인으로 고르지 않는다(12/07: 강제 종료를 network로, 통신 손실을 app 0.43으로 답했다)."""
    lines = ["Connection closed by remote peer", "Root Cause (first observed failure):", "step 10"]
    assert model.pick(lines, [("symptom", 1.0), ("app", 0.43), ("none", 0.9)]) == ("none", 0.9, None)
    assert model.pick(lines, [("symptom", 1.0), ("app", 0.61), ("none", 0.9)])[:2] == ("app", 0.61)
