"""모델 기록 (ADR-45, GPU-191): 종료 사건의 로그 끝부분을 모델에 보내고 답을 기록만 한다."""
import json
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
        if "|=" in query:       # 단서 조회(실패 줄 · 진행 줄)는 이 시험에서 비워 둔다
            return []
        seen.update(query=query, start=start, end=end, limit=limit)
        return [("p", "2026-12-04T09:00:01Z step 10"), ("p", "2026-12-04T09:00:02Z step 10"), ("p", ""),
                ("p", "init.download_failed (403) Forbidden")]

    def ask(lines):
        seen["lines"] = lines
        return "m1", [("none", 0.9), ("infra", 0.98)]

    r, answers, failures = recorder(tail, ask)
    r.judge(ASKED)
    # 컨테이너를 가리지 않고 그 작업 · 세대의 Pod 전부를 본다
    assert seen["query"] == ('{k8s_cluster_name="eks-a", k8s_namespace_name="training",'
                             ' k8s_pod_name=~"job\\\\-8390e869\\\\-g0002\\\\-.+"}'
                             ' | line_format `{{ trunc 2000 __line__ }}`')       # 긴 줄은 Loki가 잘라서 준다
    assert (seen["start"], seen["end"]) == (T0 - timedelta(minutes=10), T0 + timedelta(minutes=1))
    assert seen["lines"] == ["<TS> step <SEQ>", "init.download_failed (403) Forbidden"]     # 시각만 다른 줄은 한 번만
    assert answers == [model.Answer(ASKED, "m1", "infra", 0.98, "init.download_failed (403) Forbidden", 2,
                                    raw_line="init.download_failed (403) Forbidden")]
    assert failures == []


def test_judge_reads_past_repeated_summaries_to_reach_the_cause_line():
    # 12/08: 랭크마다 같은 종료 요약이 끝 60줄을 채워 그 앞의 원인 줄이 모델에 안 갔다
    summary = [f"summary line {chr(97 + i)}" for i in range(30)]
    raw = [("p", f"loading shard {chr(97 + i // 26)}{chr(97 + i % 26)}") for i in range(100)]
    raw += [("p", "ModuleNotFoundError: No module named 'x'")] + [("p", line) for _ in range(4) for line in summary]
    seen = {}

    def tail(query, start, end, limit):
        if "|=" in query:
            return []
        seen["limit"] = limit
        return raw[-limit:]

    def ask(lines):
        seen["lines"] = lines
        return "m1", [("none", 0.9)] * len(lines)

    r, _, failures = recorder(tail, ask)
    r.judge(ASKED)
    assert seen["limit"] == model.READ_LINES
    assert len(seen["lines"]) == model.TAIL_LINES       # 모델 서버가 받는 줄 수를 넘지 않는다
    assert "ModuleNotFoundError: No module named 'x'" in seen["lines"]
    assert seen["lines"][-30:] == summary and failures == []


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

    r, answers, failures = recorder(lambda *a: [("p", "x")], ask)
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
    r, answers, failures = recorder(lambda *a: [("p", "x")], lambda lines: ("m1", [("whatever", 0.9)]))
    r.submit(ASKED)
    r.queue.join()
    assert answers == [] and "약속과 다르다" in failures[0][0]


def test_recorded_line_is_cut():
    r, answers, _ = recorder(lambda *a: [("p", "E" * 1000)], lambda lines: ("m1", [("app", 0.9)]))
    r.judge(ASKED)
    assert len(answers[0].line) == model.LINE_CHARS


def test_pick_ignores_symptom_lines_and_unsure_answers():
    """증상 줄과 확신이 낮은 답은 원인으로 고르지 않는다(12/07: 강제 종료를 network로, 통신 손실을 app 0.43으로 답했다)."""
    lines = ["Connection closed by remote peer", "Root Cause (first observed failure):", "step 10"]
    assert model.pick(lines, [("symptom", 1.0), ("app", 0.43), ("none", 0.9)]) == ("none", 0.9, None)
    assert model.pick(lines, [("symptom", 1.0), ("app", 0.61), ("none", 0.9)])[:2] == ("app", 0.61)


# --- 줄 밖의 단서: 종료 코드와 멈춘 시간 (12/07 주입 작업 31개로 확인한 규칙) ---

POD0, POD1 = "job-8390e869-g0002-workers-0-0-abcde", "job-8390e869-g0002-workers-0-1-fghij"


def failed(code):
    return f"E1204 08:57:17.1 1 site-packages/torch/distributed/elastic/multiprocessing/api.py:869] failed (exitcode: {code}) local_rank: 0"


def progress(seconds_before, step):
    ts = (T0 - timedelta(seconds=seconds_before)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    return ("sidecar", json.dumps({"ts": ts, "event": "progress.sent", "step": step, "status": "RUNNING"}))


def test_exit_codes_take_the_rank_from_the_pod_name():
    assert model.exit_codes([(POD1, failed(-9)), (POD0, failed(-6)), (POD1, failed(1)), ("other", failed(1))]) == {1: -9, 0: -6}


def test_stalled_seconds_counts_from_the_last_step_that_advanced():
    lines = [progress(700, 300), progress(670, 305), progress(640, 305), progress(30, 305), ("sidecar", "not json")]
    assert model.stalled_seconds(lines, T0) == 670
    assert model.stalled_seconds([], T0) is None


def test_stalled_seconds_survives_a_last_step_right_before_death():
    """12/07 통신 버리기(55d0420c): 9분 35초 멈췄다가 죽기 4초 전에 step이 한 칸 올랐다."""
    lines = [progress(610, 206), progress(580, 207), progress(5, 208), progress(2, 208)]
    assert model.stalled_seconds(lines, T0) == 575
    assert model.clue({0: -6, 1: -6}, model.stalled_seconds(lines, T0)) == "network"
    assert model.stalled_seconds([progress(60, 10), progress(30, 30), progress(1, 49)], T0) == 30    # 평소(30초마다 오른다)


def test_stalled_seconds_ignores_timestamps_it_cannot_trust():
    naive = ("sidecar", json.dumps({"ts": "2026-12-07T08:00:00", "event": "progress.sent", "step": 1}))
    lines = [progress(60, 10), progress(30, 30), naive, progress(86400, 0), progress(-3600, 99)]   # 시간대 없음 · 창 밖
    assert model.stalled_seconds(lines, T0) == 30
    assert model.stalled_seconds([naive], T0) is None


def test_clue_rules():
    assert model.clue({0: -6, 1: -9}, 5) == "killed"                # 누가 죽였다
    assert model.clue({0: -6, 1: -6}, 603) == "network"             # 같이 abort + 오래 멈춤
    assert model.clue({0: -6, 1: -6}, 20) == "unknown"              # 멈춘 적 없이 같이 abort
    assert model.clue({1: -6}, 304) == "unknown"                    # 한 랭크만 abort(통신 끊기와 못 가른다)
    assert model.clue({0: 1, 1: 1}, 9) == "exception"
    assert model.clue({}, None) == "unknown"                        # Pod가 통째로 사라짐


def test_judge_records_the_clue_next_to_the_model_answer():
    def tail(query, start, end, limit):
        if "failed (exitcode" in query:
            return [(POD0, failed(-6)), (POD1, failed(-6))]
        if "progress.sent" in query:
            assert start == T0 - timedelta(minutes=20) and 'k8s_container_name="ckpt-sidecar"}' in query
            return [progress(650, 300), progress(620, 304), progress(20, 304)]
        return [(POD0, "socketProgress: Connection closed by remote peer")]

    r, answers, _ = recorder(tail, lambda lines: ("m1", [("symptom", 1.0)]))
    r.judge(ASKED)
    (a,) = answers
    assert (a.category, a.clue, a.codes, a.stalled) == ("none", "network", "0:-6 1:-6", 620)


def test_clue_lookup_failure_keeps_the_model_answer():
    def tail(query, start, end, limit):
        if "|=" in query:
            raise TimeoutError("loki slow")
        return [(POD0, "x")]

    r, answers, failures = recorder(tail, lambda lines: ("m1", [("app", 0.9)]))
    r.judge(ASKED)
    assert (answers[0].category, answers[0].clue, answers[0].codes) == ("app", "unknown", "") and failures == []


def test_judge_records_how_long_the_model_took(monkeypatch):
    clock = iter([100.0, 109.5])
    monkeypatch.setattr(model.time, "monotonic", lambda: next(clock))
    r, answers, _ = recorder(lambda *a: [(POD0, "RuntimeError: boom")], lambda lines: ("m1", [("app", 0.9)]))
    r.judge(ASKED)
    assert answers[0].ask_seconds == 9.5


def test_start_asks_once_per_job_generation_and_remembers_the_answer():
    calls = []

    def ask(lines):
        calls.append(lines)
        return "m1", [("infra", 0.98)]

    r, answers, _ = recorder(lambda q, *a: [] if "|=" in q else [("p", "2026-12-04T09:00:01Z AccessDenied")], ask)
    assert r.answer("8390e869", 2) is None      # 묻지 않았다
    r.start(ASKED)
    r.start(ASKED)
    r.queue.join()
    got = r.answer("8390e869", 2)
    assert len(calls) == 1 and got is answers[0] and got.category == "infra"
    # 사건에는 정규화 전 줄을 싣는다
    assert got.line == "<TS> AccessDenied" and got.raw_line == "2026-12-04T09:00:01Z AccessDenied"
    assert r.answer("8390e869", 3) is None      # 다른 세대


def test_answer_says_asking_until_the_model_replies():
    gate = threading.Event()

    def ask(lines):
        gate.wait(2)
        return "m1", [("none", 0.9)]

    r, _, _ = recorder(lambda q, *a: [] if "|=" in q else [("p", "x")], ask)
    r.start(ASKED)
    assert r.answer("8390e869", 2) == model.ASKING
    gate.set()
    r.queue.join()
    assert r.answer("8390e869", 2).category == "none"


def test_a_failed_start_is_remembered_as_no_answer_and_not_asked_again():
    calls = []

    def ask(lines):
        calls.append(lines)
        raise TimeoutError("model down")

    r, _, failures = recorder(lambda q, *a: [("p", "x")], ask)
    r.start(ASKED)
    r.queue.join()
    r.start(ASKED)
    r.queue.join()
    assert r.answer("8390e869", 2) is None and len(calls) == 1 and len(failures) == 1


def test_old_answers_are_forgotten(monkeypatch):
    r, _, _ = recorder(lambda q, *a: [] if "|=" in q else [("p", "x")], lambda lines: ("m1", [("none", 0.9)]))
    clock = [1000.0]
    monkeypatch.setattr(model.time, "monotonic", lambda: clock[0])
    r.start(ASKED)
    r.queue.join()
    clock[0] += model.KEEP_SECONDS + 1
    r.start(model.Asked("e2", "eks-a", "other", 1, T0, "app", "restart_in_place"))
    r.queue.join()
    assert ("8390e869", 2) not in r.asked and ("other", 1) in r.asked
