"""HTTP 입구. 실행: uvicorn classifier.app:create_app --factory --host 0.0.0.0 --port 8080

환경 변수
  KAFKA_BOOTSTRAP  브로커 주소. 없으면 표준 출력으로만 낸다(로컬 확인용)
  REQUIRE_KAFKA    true면 KAFKA_BOOTSTRAP 없이 시작하지 않는다. 배포 매니페스트는 항상 true
  MIMIR_URL        예 http://mimir:9009. 없으면 수집 경로를 확인할 수 없어 전부 hold로 낸다
  LOKI_URL         예 http://loki:3100. trainer 로그에서 작업 실패 사건의 죽은 노드와 GPU 메모리 부족 줄을 찾는다.
                   없으면 노드 없이, 메모리 부족은 종료 사유(OOMKilled)로만 판정한다
  OTLP_ENDPOINT    예 http://tempo-distributor:4318. 있으면 발행한 사건마다 trace를 보낸다(trace.py). 없으면 안 보낸다
  MODEL_URL        예 http://classifier-model:8080. LOKI_URL과 같이 있으면 종료 신호마다 모델에 물어 그 답으로 조치를 정한다(model.py).
                   조치는 바꾸지 않는다. 없으면 안 묻는다
  RULE_VERSION     rules.yaml의 git SHA 앞 7자 (이미지 빌드 때 넣음). Kafka 헤더로 나간다
  SITE_EVIDENCE    true면 사이트 신호에 AWS API로 본 터널 · 인스턴스 근거를 읽어 원인을 나눠 낸다(site_evidence,
                   docs/fault-event.md 2.2절). MIMIR_URL이 필요하다. 없으면 꺼짐(기본) = 사이트 사건이 지금까지와 같다
  RECHECK_REQUEST_TOPIC · RECHECK_RESULT_TOPIC
                   HOLD 증거 재조회 요청을 읽을 토픽과 결과를 낼 토픽(recheck.py, docs/classifier.md 9절). 둘 다 있어야 켜지고
                   KAFKA_BOOTSTRAP · MIMIR_URL이 필요하다. 둘 다 없으면 꺼짐(기본). 하나만 있으면 시작하지 않는다
  LEASE_NAME       대장 선출에 쓸 Lease 이름. 있으면 Lease를 잡은 Pod만 알람을 처리한다(7절). 없으면 혼자 도는 것으로 본다
  POD_IP           LEASE_NAME과 같이 쓴다. 대기 쪽이 받은 알람을 넘겨줄 대장 주소로 Lease에 적힌다
"""
from __future__ import annotations

import ipaddress
import json
import logging
import os
import threading
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from fastapi import Body, FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

from . import dedup, intended, model, recheck, trace
from . import pipeline as p
from .enrich import Enricher, loki_first_line, mimir_query
from .event import Context
from .kafka_reader import TopicReader, kafka_consumer
from .lease import Elector, LeaseApi
from .publish import Publisher, StdoutProducer, kafka_producer
from .rules import Rules
from .signals import Signal


def _unknown_context(s: Signal) -> Context:
    """MIMIR_URL이 없을 때. 수집 경로를 확인할 수 없으니 전부 hold로 나간다."""
    return Context(az="unknown", collector_healthy=False)


DEFAULT_SIGNALS = "xid,pod_exit"     # site · spot · node_lost · job_failed · straggler · stall은 명시해야 받는다 (docs/classifier.md 2절)


def enabled_signals() -> frozenset[str]:
    return frozenset(x.strip() for x in os.environ.get("ENABLED_SIGNALS", DEFAULT_SIGNALS).split(",") if x.strip())


def pipeline_from_env() -> tuple[p.Pipeline, Callable[[], None]]:
    """파이프라인과 「기억 복원」 함수. 복원은 알람을 처리하기 직전에 부른다(혼자 돌면 시작할 때, 아니면 대장이 됐을 때)."""
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP")
    if not bootstrap and os.environ.get("REQUIRE_KAFKA", "").lower() == "true":
        raise RuntimeError("REQUIRE_KAFKA=true인데 KAFKA_BOOTSTRAP이 없다")
    producer = kafka_producer(bootstrap) if bootstrap else StdoutProducer()
    mimir = os.environ.get("MIMIR_URL")
    loki = os.environ.get("LOKI_URL")
    site_evidence = os.environ.get("SITE_EVIDENCE", "").lower() == "true"
    enrich = (Enricher(mimir_query(mimir), loki_first_line(loki) if loki else None, site_evidence=site_evidence)
              if mimir else _unknown_context)
    signals = enabled_signals()
    p.log("startup", kafka=bootstrap or "stdout", mimir=mimir or "none", loki=loki or "none", signals=sorted(signals),
          otlp=os.environ.get("OTLP_ENDPOINT") or "none", model=os.environ.get("MODEL_URL") or "none",
          site_evidence=site_evidence)
    lifecycle = intended.Lifecycle()
    pipeline = p.Pipeline(Rules.load(), Publisher(producer, os.environ.get("RULE_VERSION", "dev")), enrich, lifecycle,
                          signals, enrich.nodes_not_ready if mimir else None)
    otlp = os.environ.get("OTLP_ENDPOINT")
    if otlp:
        pipeline.tracer = tracer(trace.http_send(otlp), pipeline)
    model_url = os.environ.get("MODEL_URL")
    if model_url and loki:
        pipeline.model = recorder(model.loki_tail(loki), model.http_ask(model_url), pipeline)
    rechecks = recheck_from_env(pipeline, enrich if mimir else None, producer if bootstrap else None, lifecycle)
    if not bootstrap:
        return pipeline, lambda: None
    return pipeline, lambda: restore_from_kafka(bootstrap, pipeline, lifecycle, rechecks)


def recheck_from_env(pipeline: p.Pipeline, enrich: Enricher | None, producer,
                     lifecycle: intended.Lifecycle) -> tuple[str, recheck.Inbox, recheck.Handler] | None:
    """HOLD 증거 재조회를 켰으면 (요청 토픽, 받은 요청 기억, 처리기). 꺼져 있으면 None."""
    request_topic, result_topic = os.environ.get("RECHECK_REQUEST_TOPIC"), os.environ.get("RECHECK_RESULT_TOPIC")
    if not request_topic and not result_topic:
        return None
    if not (request_topic and result_topic and enrich and producer):
        raise RuntimeError("재조회는 RECHECK_REQUEST_TOPIC · RECHECK_RESULT_TOPIC · KAFKA_BOOTSTRAP · MIMIR_URL이 모두 있어야 한다")
    requests = Counter("classifier_recheck_requests", "HOLD 증거 재조회 요청 (처리 결과별)", ["outcome"],
                       registry=pipeline.registry)
    inbox = recheck.Inbox(lifecycle)
    handler = recheck.Handler(inbox, recheck.Results(producer, result_topic),
                              recheck.investigator(enrich.failed_execution, pipeline.republish),
                              lambda outcome: requests.labels(outcome).inc(),
                              # VPN 상태 재확인(GPU-220)은 사이트 근거(SITE_EVIDENCE)를 읽을 때만. 아니면 그 요청은 lookup_failed
                              vpn=recheck.vpn_investigator(enrich.site_now, pipeline.rules.site_back, pipeline.recover_site)
                              if enrich.site_evidence else None)
    p.log("recheck.enabled", request_topic=request_topic, result_topic=result_topic, vpn=enrich.site_evidence)
    return request_topic, inbox, handler


def recorder(tail: model.Tail, ask: model.Ask, pipeline: p.Pipeline) -> model.Recorder:
    """종료 신호를 받으면 불린다(start). 큐에 넣기만 하고 돌아온다(로그 조회 · 모델 요청은 별도 스레드).
    답이 오면 로그 model.verdict로 남기고, 사건을 낼 때 pipeline이 꺼내 쓴다(그때 model.applied · 지표)."""
    def answered(a: model.Answer) -> None:
        p.log("model.verdict", job_id=a.asked.job_id, generation=a.asked.generation, model_category=a.category,
              confidence=a.confidence, line=a.line, lines=a.lines, model=a.model,
              clue=a.clue, exit_codes=a.codes, stalled_seconds=a.stalled, ask_seconds=a.ask_seconds)

    def failed(reason: str, asked: model.Asked) -> None:
        pipeline.model_failed.inc()
        p.log("model.failed", reason=reason, job_id=asked.job_id, generation=asked.generation)

    return model.Recorder(tail, ask, answered, failed)


def tracer(send: Callable[[dict[str, Any]], None], pipeline: p.Pipeline):
    """발행 직후 불린다. 끝 시각을 지금으로 찍어 큐에 넣기만 하고 돌아온다(전송은 별도 스레드)."""
    def failed(reason: str) -> None:
        pipeline.trace_failed.inc()
        p.log("trace.export_failed", reason=reason)

    exporter = trace.Exporter(send, failed)

    def submit(event: dict[str, Any], alert: str, type_: str, received: datetime, waited: bool) -> None:
        exporter.submit(trace.build(event, alert=alert, type_=type_, received_at=received,
                                    published_at=datetime.now(timezone.utc), waited=waited))

    return submit


def restore_from_kafka(bootstrap: str, pipeline: p.Pipeline, lifecycle: intended.Lifecycle,
                       rechecks: tuple[str, recheck.Inbox, recheck.Handler] | None = None) -> None:
    """기억을 Kafka에서 되살린 뒤에 돌아온다. 실패하면 예외로 시작을 멈춘다(기억 없이 받으면 같은 사건을 또 낸다)."""
    def restore(envelope: dict[str, Any]) -> None:
        pipeline.restore(envelope)
        if rechecks:
            rechecks[1].restore(envelope)       # 재조회로 낸 사건이면 그 요청을 이미 받은 것으로

    faults = TopicReader(kafka_consumer(bootstrap), "gpu.fault", timedelta(seconds=dedup.KEEP_SECONDS), restore)
    faults.catch_up()
    faults.close()      # 처리하는 쪽은 대장 하나라 그 뒤로 내가 낸 것은 내가 기억한다. 이어 읽지 않는다

    jobs = TopicReader(kafka_consumer(bootstrap), "job.lifecycle", intended.KEEP,
                       lambda e: lifecycle.apply(e, datetime.now(timezone.utc)),
                       on_health=lambda healthy: setattr(lifecycle, "healthy", healthy))
    jobs.catch_up()
    jobs.follow()
    if rechecks:
        follow_rechecks(bootstrap, rechecks[0], rechecks[2])


def follow_rechecks(bootstrap: str, topic: str, handler: recheck.Handler) -> None:
    """재조회 요청 토픽을 따로 스레드에서 읽기 시작한다. 알람 처리를 기다리게 하지 않는다: 밀린 요청은 조사에 시간이 걸리고,
    토픽이 아직 없을 수도 있다. 여기서 실패하면 로그만 남기고 재조회 없이 돈다(다시 읽으려면 Pod를 다시 띄운다).
    최근 TTL만큼 되읽는다: 대장이 바뀌는 사이에 온 요청을 놓치지 않는다. 이미 낸 것은 Inbox.restore가, 만료된 것은 expires_at이 거른다."""
    def run() -> None:
        try:
            reader = TopicReader(kafka_consumer(bootstrap), topic, recheck.TTL,
                                 lambda e: handler.handle(e, datetime.now(timezone.utc)),
                                 on_health=lambda healthy: p.log("recheck.reader", healthy=healthy))
            reader.catch_up(timeout=recheck.TTL.total_seconds())
            reader.follow()
        except Exception as e:
            p.log("recheck.reader_failed", topic=topic, reason=repr(e))

    threading.Thread(target=run, name="recheck", daemon=True).start()


def _die(reason: str) -> None:
    """프로세스를 바로 끝낸다. 쿠버네티스가 다시 띄우면 대기 쪽으로 시작한다."""
    p.log("exit", reason=reason)
    os._exit(1)


PORT = 8080
FORWARDED = "x-classifier-forwarded"    # 대기 쪽이 넘겨준 요청. 받은 쪽이 대장이 아니어도 다시 넘기지 않는다
FORWARD_TIMEOUT = 15.0                  # 대장이 Kafka 전달 확인을 기다리는 시간(10초)보다 길게
MAX_RESPONSE = 64 * 1024                # 대장의 응답은 처리 결과별 개수라 작다. 그보다 큰 것은 읽지 않는다


def leader_url(address: str) -> str | None:
    """Lease에 적힌 값이 「IP:우리 포트」일 때만 주소로 쓴다. 누가 Lease에 다른 값을 적어도 그리로 보내지 않는다."""
    host, _, port = address.rpartition(":")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return None
    if port != str(PORT) or ip.is_loopback or ip.is_link_local or ip.is_unspecified or ip.is_multicast:
        return None
    return f"http://[{ip}]:{PORT}/alerts" if ip.version == 6 else f"http://{ip}:{PORT}/alerts"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """리다이렉트를 따라가지 않는다. 검증한 주소가 아닌 곳으로 요청이 넘어가지 않게."""

    def redirect_request(self, *args, **kwargs):
        return None


_opener = urllib.request.build_opener(_NoRedirect)


def forward(address: str, body: dict[str, Any]) -> Response:
    """받은 웹훅을 대장에게 그대로 보내고 대장의 응답을 돌려준다. 대장에 못 닿으면 503 → Alertmanager가 다시 보낸다."""
    url = leader_url(address)
    if url is None:
        p.log("forward.bad_address", address=address)
        raise HTTPException(status_code=503, detail="대장 주소를 알 수 없다")
    req = urllib.request.Request(url, data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json", FORWARDED: "1"})
    try:
        with _opener.open(req, timeout=FORWARD_TIMEOUT) as r:
            return Response(r.read(MAX_RESPONSE), status_code=r.status, media_type="application/json")
    except urllib.error.HTTPError as e:
        return Response(e.read(MAX_RESPONSE), status_code=e.code, media_type="application/json")
    except OSError as e:        # 주소 · 원인은 로그에만 남긴다
        p.log("forward.failed", address=address, reason=repr(e))
        raise HTTPException(status_code=503, detail="대장에 닿지 못함") from e


def create_app(pipeline: p.Pipeline | None = None, lease_api=None) -> FastAPI:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    restore: Callable[[], None] = lambda: None
    if pipeline is None:
        pipeline, restore = pipeline_from_env()

    active = threading.Event()      # 알람을 처리하는 중인가: 대장이고 기억 복원이 끝났다
    Gauge("classifier_leader", "이 Pod가 알람을 처리하는가 (1 = 대장이고 기억 복원이 끝남)",
          registry=pipeline.registry).set_function(lambda: float(active.is_set()))

    def lead() -> None:
        try:
            restore()
        except Exception:           # 기억 없이 받으면 같은 사건을 또 낸다. 내려놓고 다른 쪽이 잡게 한다
            p.logger.exception("restore failed")
            _die("restore failed")
        active.set()

    elector = None
    lease = os.environ.get("LEASE_NAME")
    if lease_api is None and lease:
        lease_api = LeaseApi(lease, os.environ["KUBERNETES_SERVICE_HOST"], os.environ["KUBERNETES_SERVICE_PORT"])
    if lease_api is not None:
        # 갱신하지 못한 대장은 처리를 멈춰야 한다. 기억도 버려야 하므로(그 사이 새 대장이 낸 것을 모른다) 프로세스를 끝낸다
        elector = Elector(lease_api, os.environ.get("HOSTNAME", "local"), f"{os.environ.get('POD_IP', '127.0.0.1')}:{PORT}",
                          lead, lambda: _die("lease lost"))
    else:
        restore()                   # 혼자 돈다. 복원이 끝나야 포트를 연다. 실패하면 예외로 시작을 멈춘다
        active.set()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        """기다리는 Pod 종료 신호를 1초마다 확인하는 타이머 + 대장 선출."""
        stop = threading.Event()

        def tick() -> None:
            while not stop.wait(1.0):
                try:
                    pipeline.flush(datetime.now(timezone.utc))
                except Exception:
                    p.logger.exception("flush failed")

        threading.Thread(target=tick, name="flush", daemon=True).start()
        lease_thread = threading.Thread(target=elector.run, args=(stop,), name="lease", daemon=True) if elector else None
        if lease_thread:
            lease_thread.start()
        yield
        stop.set()
        if lease_thread:
            lease_thread.join(10.0)     # 대장이면 Lease를 비우고 끝난다

    app = FastAPI(title="classifier", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)

    # def(동기)라서 스레드 풀에서 돈다. Kafka 전달 확인을 기다려도 다른 요청을 막지 않는다
    @app.post("/alerts")
    def alerts(request: Request, body: dict[str, Any] = Body(...)):
        """Alertmanager 웹훅. 전달 실패가 하나라도 있으면 503 → Alertmanager가 묶음을 다시 보낸다(이미 낸 것은 중복 제거로 걸러짐)."""
        if not active.is_set():     # 대기 쪽이거나 대장이 된 직후 복원 중. Service는 두 Pod에 번갈아 보낸다
            leader = elector.leader_address if elector else None
            if leader is None or FORWARDED in request.headers:
                raise HTTPException(status_code=503, detail="처리할 대장이 없다")
            return forward(leader, body)
        items = body.get("alerts")
        if not isinstance(items, list):
            raise HTTPException(status_code=400, detail="alerts 배열이 없다")
        now = datetime.now(timezone.utc)
        counts: dict[str, int] = {}
        for alert in items:
            outcome = pipeline.handle(alert, now) if isinstance(alert, dict) else p.REJECTED
            counts[outcome] = counts.get(outcome, 0) + 1
        if counts.get(p.PUBLISH_FAILED):
            raise HTTPException(status_code=503, detail=counts)
        return counts

    # async라서 스레드 풀을 쓰지 않는다. 알람이 풀(40개)보다 많이 줄 서 있어도 바로 답해야 한다:
    # 못 답하면 kubelet이 liveness 실패로 대장을 재시작하고, 기다리던 Pod 종료 알람이 사라진다 (GPU-421)
    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(pipeline.registry), media_type=CONTENT_TYPE_LATEST)

    return app
