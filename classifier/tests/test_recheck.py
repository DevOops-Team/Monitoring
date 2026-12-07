import copy
import json
from datetime import datetime, timedelta, timezone

import pytest

from classifier import recheck
from classifier.intended import Lifecycle

NOW = datetime(2026, 12, 7, 6, 30, 0, tzinfo=timezone.utc)

# Backend #59가 실제로 만드는 봉투 (한송이 2026-12-07)
ENVELOPE = {
    "event_id": "hold-recheck-fault-example-01-0132e2d2-bb81-4222-8f8a-9a4060904c5d",
    "schema_version": 1,
    "type": "recovery.evidence_recheck_requested",
    "occurred_at": "2026-12-07T06:30:00.000Z",
    "source": "backend",
    "cluster": "eks-a",
    "job_id": "abc12345",
    "generation": 2,
    "payload": {
        "request_id": "0132e2d2-bb81-4222-8f8a-9a4060904c5d",
        "action": "recheck_fault",
        "source_event_id": "fault-example-01",
        "recovery_id": "fault-example-01",
        "hold_recorded_at": 1796624970,
        "reason_code": "old_placement_mismatch",
        "expires_at": int((NOW + timedelta(minutes=15)).timestamp()),
        "node": "node-a",
    },
}


def envelope(**payload):
    e = copy.deepcopy(ENVELOPE)
    top = {k: payload.pop(k) for k in ("type", "cluster", "job_id", "generation") if k in payload}
    e.update(top)
    e["payload"].update(payload)
    return e


def inbox(*events):
    life = Lifecycle()
    for type_, generation in events:
        life.apply({"type": type_, "job_id": "abc12345", "generation": generation}, NOW)
    return recheck.Inbox(life)


def test_accepts_backend_example():
    outcome, r = inbox(("job.submitted", 2)).accept(ENVELOPE, NOW)
    assert outcome == recheck.ACCEPTED
    assert (r.cluster, r.job_id, r.generation, r.node) == ("eks-a", "abc12345", 2, "node-a")
    assert (r.request_id, r.source_event_id) == ("0132e2d2-bb81-4222-8f8a-9a4060904c5d", "fault-example-01")
    assert r.reason_code == "old_placement_mismatch"


def test_node_is_optional():
    e = envelope()
    del e["payload"]["node"]
    outcome, r = inbox().accept(e, NOW)
    assert outcome == recheck.ACCEPTED and r.node is None


@pytest.mark.parametrize("change", [{"action": "recheck_placement"}, {"action": "recheck_init"},
                                    {"type": "recovery.held"}])
def test_other_services_requests_are_not_ours(change):
    assert inbox().accept(envelope(**change), NOW) == (recheck.NOT_OURS, None)


def test_expired():
    outcome, _ = inbox().accept(ENVELOPE, NOW + timedelta(minutes=15))
    assert outcome == recheck.EXPIRED


def test_same_request_only_once():
    box = inbox()
    assert box.accept(ENVELOPE, NOW)[0] == recheck.ACCEPTED
    assert box.accept(ENVELOPE, NOW + timedelta(seconds=5))[0] == recheck.DUPLICATE
    # 운영자가 다시 누르면 request_id가 새로 나온다 → 다른 요청
    assert box.accept(envelope(request_id="11111111-2222-3333-4444-555555555555"), NOW)[0] == recheck.ACCEPTED


def test_seen_requests_are_forgotten_after_expiry():
    box = inbox()
    box.accept(ENVELOPE, NOW)
    box.accept(envelope(request_id="later", expires_at=int((NOW + timedelta(hours=1)).timestamp())),
               NOW + timedelta(minutes=16))
    assert list(box._seen) == [("fault-example-01", "later")]


@pytest.mark.parametrize("events", [
    [("job.submitted", 2), ("job.submitted", 3)],       # 세대가 올랐다
    [("job.submitted", 2), ("job.cancelled", 2)],       # 사용자 중단
    [("job.submitted", 2), ("job.fenced", 2)],          # 펜싱
])
def test_finished_execution_is_inactive(events):
    outcome, r = inbox(*events).accept(ENVELOPE, NOW)
    assert outcome == recheck.INACTIVE and r.generation == 2


def test_failed_generation_is_still_active():
    # job.failed는 의도된 종료가 아니다. unclassified_job_failure 요청이 바로 이 경우다
    assert inbox(("job.submitted", 2), ("job.failed", 2)).accept(ENVELOPE, NOW)[0] == recheck.ACCEPTED


@pytest.mark.parametrize("change", [
    {"generation": "2"}, {"generation": True}, {"expires_at": "1796625900"}, {"request_id": ""},
    {"source_event_id": None}, {"cluster": 'eks-a"} or {x="'}, {"job_id": "abc|123"}, {"node": "node a"},
])
def test_malformed_request_is_invalid(change):
    assert inbox().accept(envelope(**change), NOW) == (recheck.INVALID, None)


class FakeProducer:
    def __init__(self, error=None, pending=0):
        self.sent, self.error, self.pending = [], error, pending

    def produce(self, topic, *, key, value, headers, on_delivery):
        self.sent.append((topic, key, json.loads(value)))
        on_delivery(self.error, None)

    def flush(self, timeout):
        return self.pending


REQUEST = recheck.parse(ENVELOPE)


def test_result_envelope_matches_request():
    producer = FakeProducer()
    recheck.Results(producer, "results").publish(REQUEST, recheck.NO_EVIDENCE, NOW)
    (topic, key, env), = producer.sent
    assert (topic, key) == ("results", b"abc12345")         # 요청과 같은 파티션 키
    assert env == {
        "event_id": "hold-recheck-result/fault-example-01/0132e2d2-bb81-4222-8f8a-9a4060904c5d",
        "schema_version": 1, "type": "recovery.evidence_recheck_result", "occurred_at": "2026-12-07T06:30:00Z",
        "source": "classifier", "cluster": "eks-a", "job_id": "abc12345", "generation": 2,
        "payload": {"request_id": "0132e2d2-bb81-4222-8f8a-9a4060904c5d", "source_event_id": "fault-example-01",
                    "action": "recheck_fault", "result_code": "no_evidence"},
    }


def test_result_event_id_is_unambiguous():
    def event_id(source_event_id, request_id):
        r = recheck.parse(envelope(source_event_id=source_event_id, request_id=request_id))
        return recheck.result(r, recheck.NO_EVIDENCE, NOW)["event_id"]
    assert event_id("a-b", "c") != event_id("a", "b-c")
    with pytest.raises(ValueError):         # 구분자는 ID에 들어올 수 없다
        recheck.parse(envelope(request_id="a/b"))


def test_new_event_id_only_when_published():
    env = recheck.result(REQUEST, recheck.PUBLISHED, NOW, new_event_id="4bf92f3577b34da6a3ce929d0e0e4736")
    assert env["payload"]["new_event_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    for code in (recheck.LOOKUP_FAILED, recheck.INACTIVE):
        assert "new_event_id" not in recheck.result(REQUEST, code, NOW)["payload"]


@pytest.mark.parametrize("code, new_event_id", [
    (recheck.PUBLISHED, None), (recheck.NO_EVIDENCE, "4bf92f3577b34da6a3ce929d0e0e4736"),
    (recheck.EXPIRED, None), (recheck.DUPLICATE, None), ("accepted", None),
])
def test_wrong_result_is_not_built(code, new_event_id):
    with pytest.raises(ValueError):
        recheck.result(REQUEST, code, NOW, new_event_id)


@pytest.mark.parametrize("producer", [FakeProducer(error="broker down"), FakeProducer(pending=1)])
def test_undelivered_result_raises(producer):
    with pytest.raises(RuntimeError):
        recheck.Results(producer, "results").publish(REQUEST, recheck.NO_EVIDENCE, NOW)


def handler(investigate, producer=None, events=()):
    producer, counts = producer or FakeProducer(), []
    h = recheck.Handler(inbox(*events), recheck.Results(producer, "results"), investigate, counts.append)
    return h, producer, counts


def result_codes(producer):
    return [env["payload"]["result_code"] for _, _, env in producer.sent]


def test_handler_publishes_new_event_id():
    seen = []
    h, producer, counts = handler(lambda r, now: seen.append(r) or "4bf92f3577b34da6a3ce929d0e0e4736")
    assert h.handle(ENVELOPE, NOW) == recheck.PUBLISHED
    assert seen == [REQUEST] and counts == ["published"]
    assert producer.sent[0][2]["payload"]["new_event_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"


def test_handler_no_evidence():
    h, producer, _ = handler(lambda r, now: None)
    assert h.handle(ENVELOPE, NOW) == recheck.NO_EVIDENCE and result_codes(producer) == ["no_evidence"]


def _raise(error):
    def investigate(*args):
        raise error
    return investigate


@pytest.mark.parametrize("error", [recheck.LookupFailed("mimir timeout"), KeyError("bug")])
def test_handler_lookup_failed_and_bugs_do_not_escape(error):
    h, producer, _ = handler(_raise(error))
    assert h.handle(ENVELOPE, NOW) == recheck.LOOKUP_FAILED and result_codes(producer) == ["lookup_failed"]


def test_handler_inactive_execution_is_answered_without_investigating():
    h, producer, _ = handler(_raise(AssertionError("조사하면 안 된다")),
                             events=[("job.submitted", 2), ("job.cancelled", 2)])
    assert h.handle(ENVELOPE, NOW) == recheck.INACTIVE and result_codes(producer) == ["execution_inactive"]


def test_handler_answers_nothing_for_filtered_requests():
    h, producer, counts = handler(lambda r, now: None)
    h.handle(ENVELOPE, NOW)
    outcomes = [h.handle(ENVELOPE, NOW),                                    # 중복
                h.handle(envelope(request_id="late"), NOW + timedelta(hours=1)),    # 만료
                h.handle(envelope(action="recheck_init"), NOW),             # 다른 서비스 몫
                h.handle(envelope(generation="2", request_id="bad"), NOW)]  # 모양이 틀림
    assert outcomes == [recheck.DUPLICATE, recheck.EXPIRED, recheck.NOT_OURS, recheck.INVALID]
    assert len(producer.sent) == 1 and counts == ["no_evidence", *outcomes]


class FullProducer(FakeProducer):
    def produce(self, *args, **kwargs):
        raise BufferError("queue full")     # confluent-kafka가 보낼 자리가 없을 때 내는 예외


@pytest.mark.parametrize("producer", [FakeProducer(error="broker down"), FullProducer()])
def test_handler_survives_result_delivery_failure(producer):
    h, _, counts = handler(lambda r, now: None, producer=producer)
    assert h.handle(ENVELOPE, NOW) == recheck.NO_EVIDENCE
    assert counts == ["no_evidence", "result_failed"]


def test_handler_treats_empty_event_id_as_no_evidence():
    h, producer, _ = handler(lambda r, now: "")
    assert h.handle(ENVELOPE, NOW) == recheck.NO_EVIDENCE and result_codes(producer) == ["no_evidence"]


FOUND = ("signal", "context")


def test_investigator_looks_up_by_execution_and_republishes():
    asked, sent = [], []
    investigate = recheck.investigator(lambda *a: asked.append(a) or FOUND,
                                       lambda *a: sent.append(a) or ("published", "abc"))
    assert investigate(REQUEST, NOW) == "abc"
    assert asked == [("eks-a", "abc12345", 2)]          # 요청에 적힌 노드(node-a)는 넘기지 않는다
    assert sent == [(*FOUND, NOW, ("0132e2d2-bb81-4222-8f8a-9a4060904c5d", "fault-example-01"))]


def test_investigator_nothing_found_is_no_evidence():
    investigate = recheck.investigator(lambda *a: None, _raise(AssertionError("내면 안 된다")))
    assert investigate(REQUEST, NOW) is None


@pytest.mark.parametrize("find, republish", [
    (_raise(TimeoutError("mimir")), lambda *a: ("published", "abc")),       # 못 물어봤다
    (lambda *a: FOUND, lambda *a: ("hold", None)),                          # 그때 수집 경로가 죽어 있었다
    (lambda *a: FOUND, lambda *a: ("publish_failed", None)),                # gpu.fault를 못 냈다
])
def test_investigator_cannot_tell_is_lookup_failed(find, republish):
    with pytest.raises(recheck.LookupFailed):
        recheck.investigator(find, republish)(REQUEST, NOW)


# ---------- 재시작 뒤: 재조회로 이미 낸 사건의 요청은 다시 받지 않는다 ----------
def published_fault(**payload):
    return {"source": "classifier", "type": "fault.detected", "occurred_at": "2026-12-07T06:29:00Z",
            "payload": {"event_id": "4bf92f3577b34da6a3ce929d0e0e4736", "recheck_request_id": REQUEST.request_id,
                        "source_event_id": REQUEST.source_event_id, **payload}}


def test_restored_recheck_event_makes_its_request_a_duplicate():
    box = inbox()
    box.restore(published_fault())
    assert box.accept(ENVELOPE, NOW)[0] == recheck.DUPLICATE
    assert box.accept(envelope(request_id="another"), NOW)[0] == recheck.ACCEPTED


def test_restore_ignores_ordinary_and_foreign_events():
    box = inbox()
    ordinary = published_fault()
    del ordinary["payload"]["recheck_request_id"], ordinary["payload"]["source_event_id"]
    for e in (ordinary, {**published_fault(), "source": "someone-else"}, {**published_fault(), "occurred_at": "어제"},
              {"source": "classifier", "payload": None}):
        box.restore(e)
    assert box.accept(ENVELOPE, NOW)[0] == recheck.ACCEPTED


def test_restored_request_is_forgotten_after_the_ttl():
    box = inbox()
    box.restore(published_fault())      # 06:29에 냈다 → 06:44까지 기억
    box.accept(envelope(request_id="later", expires_at=int((NOW + timedelta(hours=1)).timestamp())),
               NOW + timedelta(minutes=15))
    assert list(box._seen) == [("fault-example-01", "later")]
