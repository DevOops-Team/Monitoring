"""사건 → trace (GPU-325). ID · 시각 · 부모 관계와, 전송 실패가 밖으로 새지 않는지."""
import threading
import time
from datetime import datetime, timedelta, timezone

from classifier import trace

T0 = datetime(2026, 11, 30, 3, 6, 7, tzinfo=timezone.utc)       # 원본 신호 시각
EVENT = {
    "event_id": "0af7651916cd43dd8448eb211c80319c",
    "traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
    "ts": "2026-11-30T03:06:07Z",
    "cluster": "eks-a", "node": "ip-10-0-0-1", "job_id": "89f13b76", "generation": 1, "gpu_uuid": None,
    "source": "pod", "category": "app", "suggested_action": "restart_in_place",
    "dedup_key": "p|pod|1796007967", "correlated": [{"event_id": "x"}],
}


def spans(**kw):
    kw = {"alert": "FailoverPodExit", "type_": "fault.detected",
          "received_at": T0 + timedelta(seconds=5), "published_at": T0 + timedelta(seconds=36), **kw}
    body = trace.build(EVENT, **kw)
    (resource,) = body["resourceSpans"]
    assert resource["resource"]["attributes"] == [{"key": "service.name", "value": {"stringValue": "classifier"}}]
    return {s["name"]: s for s in resource["scopeSpans"][0]["spans"]}


def attrs(span):
    return {a["key"]: next(iter(a["value"].values())) for a in span["attributes"]}


def seconds(span):
    return (int(span["endTimeUnixNano"]) - int(span["startTimeUnixNano"])) / 1e9


def test_ids_follow_the_event():
    s = spans()
    assert set(s) == {"gpu.fault", "detect", "classify"}
    assert {x["traceId"] for x in s.values()} == {EVENT["event_id"]}
    assert s["gpu.fault"]["spanId"] == "b7ad6b7169203331"       # 받는 쪽이 부모로 삼는 값
    assert "parentSpanId" not in s["gpu.fault"]
    assert s["detect"]["parentSpanId"] == s["classify"]["parentSpanId"] == "b7ad6b7169203331"
    assert len({x["spanId"] for x in s.values()}) == 3


def test_detect_and_classify_split_the_whole():
    s = spans()
    assert s["gpu.fault"]["startTimeUnixNano"] == str(int(T0.timestamp()) * 10**9)
    assert (seconds(s["detect"]), seconds(s["classify"]), seconds(s["gpu.fault"])) == (5.0, 31.0, 36.0)
    assert s["detect"]["endTimeUnixNano"] == s["classify"]["startTimeUnixNano"]


def test_attributes_skip_null_and_keep_types():
    s = spans(waited=True)
    root = attrs(s["gpu.fault"])
    assert root["job_id"] == "89f13b76" and root["generation"] == "1" and root["alert"] == "FailoverPodExit"
    assert root["type"] == "fault.detected" and "gpu_uuid" not in root
    assert attrs(s["classify"]) == {"correlated": "1", "waited": True}


def test_signal_later_than_arrival_does_not_go_negative():
    s = spans(received_at=T0 - timedelta(seconds=2), published_at=T0 - timedelta(seconds=1))
    assert seconds(s["detect"]) == seconds(s["classify"]) == seconds(s["gpu.fault"]) == 0.0


def drained(e, timeout=2.0):
    """큐가 다 비워질 때까지 기다린다. queue.join()은 전송 스레드가 죽으면 영원히 멈추므로 쓰지 않는다."""
    deadline = time.monotonic() + timeout
    while e.queue.unfinished_tasks and time.monotonic() < deadline:
        time.sleep(0.01)
    return e.queue.unfinished_tasks == 0


def test_exporter_sends_in_background_and_survives_failure():
    sent, failed = [], []

    def send(body):
        if body == "bad":
            raise OSError("tempo down")
        sent.append(body)

    e = trace.Exporter(send, failed.append)
    for body in ("a", "bad", "b"):
        e.submit(body)
    assert drained(e)
    assert sent == ["a", "b"]                   # 실패 뒤에도 스레드가 살아 다음 것을 보낸다
    assert failed == ["OSError('tempo down')"]


def test_exporter_drops_when_full_without_blocking():
    gate, failed = threading.Event(), []
    e = trace.Exporter(lambda _body: gate.wait(), failed.append, maxsize=1)
    for body in ("a", "b", "c", "d"):           # 하나는 전송 중에 멈춰 있고 큐는 1칸 → 적어도 둘은 버려진다
        e.submit(body)
    assert failed and set(failed) == {"queue_full"}
    gate.set()
    assert drained(e)
