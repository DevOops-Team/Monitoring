"""분류 모델에 물어보고 답을 기록만 한다 (ADR-45, GPU-191).

Pod 종료 사건을 발행한 뒤, 그 작업 · 세대의 학습 Pod 로그 끝부분을 모델 서버(classifier-model)에 보내
「판정 표가 낸 category」와 「모델이 낸 category」를 나란히 남긴다. 사건 · 조치는 바꾸지 않는다.

발행 경로 밖에서 돈다: submit은 큐에 넣기만 하고, 조회 · 요청은 별도 스레드가 한다.
모델 서버가 없거나 느리거나 틀려도 잃는 것은 기록 한 줄이다.
"""
from __future__ import annotations

import json
import queue
import re
import threading
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable

from .normalize import normalize

TAIL_LINES = 60     # 작업 하나에서 읽는 줄 수(끝에서부터). 모델 서버가 한 번에 받는 64줄 안쪽
# 원인 줄은 신호 시각보다 앞선다(enrich.py와 같은 창)
LOG_BEFORE, LOG_AFTER = timedelta(minutes=10), timedelta(minutes=1)
NONE = "none"       # 모델의 「평범한 줄」 클래스
# 원인이 아닌 줄(v3 모델부터): 어느 장애에서나 나오는 줄(상대가 연결을 끊었다 · 종료 요약 · 스택 줄). 평범한 줄처럼 고르지 않는다
SYMPTOM = "symptom"
CAUSES = frozenset({"app", "infra", "network"})
CATEGORIES = CAUSES | {NONE, SYMPTOM}       # 모델이 낼 수 있는 답. 그 밖의 값은 실패로 본다(지표 라벨로 쓰인다)
# 이보다 확신이 낮은 줄은 원인으로 고르지 않는다. 12/07 실제 작업에서 원인 줄이 없을 때의 오답이 0.43이었고 맞는 답은 0.99 이상이었다
MIN_CONFIDENCE = 0.6
LINE_CHARS = 300    # 기록에 남기는 줄 길이

# (LogQL, 시작, 끝, 줄 수) → 그 구간의 마지막 줄들(시간순)
Tail = Callable[[str, datetime, datetime, int], list[str]]
# 정규화한 줄들 → (모델 버전, 줄마다 (category, 확신도))
Ask = Callable[[list[str]], "tuple[str, list[tuple[str, float]]]"]


def loki_tail(base_url: str, timeout: float = 3.0) -> Tail:
    url = base_url.rstrip("/") + "/loki/api/v1/query_range"

    def tail(query: str, start: datetime, end: datetime, limit: int) -> list[str]:
        params = {"query": query, "start": f"{start.timestamp():.0f}", "end": f"{end.timestamp():.0f}",
                  "direction": "backward", "limit": str(limit)}
        with urllib.request.urlopen(f"{url}?{urllib.parse.urlencode(params)}", timeout=timeout) as r:
            body = json.load(r)
        if body.get("status") != "success":
            raise RuntimeError(f"Loki: {body.get('error')}")
        lines = sorted((int(ts), line) for stream in body["data"]["result"] for ts, line in stream["values"])
        return [line for _, line in lines[-limit:]]

    return tail


def http_ask(base_url: str, timeout: float = 5.0) -> Ask:
    url = base_url.rstrip("/") + "/predict"

    def ask(lines: list[str]) -> tuple[str, list[tuple[str, float]]]:
        req = urllib.request.Request(url, data=json.dumps({"lines": lines}).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = json.load(r)
        return body["model"], [(x["category"], float(x["confidence"])) for x in body["results"]]

    return ask


def pick(lines: list[str], results: list[tuple[str, float]]) -> tuple[str, float, str | None]:
    """줄마다의 답에서 작업 하나의 답을 고른다: 원인이라고 답한 줄 중 확신이 가장 높은 것.
    평범한 줄 · 증상 줄 · 확신이 낮은 줄은 고르지 않는다. 고를 줄이 없으면 none(= 모델은 원인을 모른다)."""
    causes = [(conf, category, line) for line, (category, conf) in zip(lines, results)
              if category in CAUSES and conf >= MIN_CONFIDENCE]
    if not causes:
        return NONE, max((conf for category, conf in results if category == NONE), default=0.0), None
    conf, category, line = max(causes, key=lambda x: x[0])
    return category, conf, line


@dataclass(frozen=True)
class Asked:
    """발행한 종료 사건 하나. 모델에 물어볼 대상과, 나란히 적을 판정 표의 답."""
    event_id: str
    cluster: str
    job_id: str
    generation: int
    ts: datetime            # 신호 시각
    rule_category: str
    rule_action: str


@dataclass(frozen=True)
class Answer:
    asked: Asked
    model: str              # 모델 버전(서버의 MODEL_VERSION)
    category: str
    confidence: float
    line: str | None        # 그 답을 낸 줄(정규화된 것). none이면 없다
    lines: int              # 모델에 보낸 줄 수


class Recorder:
    """큐 + 스레드. submit은 기다리지 않는다. 큐가 찼거나 조회 · 요청이 실패하면 on_fail(이유)만 부르고 버린다."""

    def __init__(self, tail: Tail, ask: Ask, on_answer: Callable[[Answer], None],
                 on_fail: Callable[[str, Asked], None], maxsize: int = 100):
        self.tail, self.ask, self.on_answer, self.on_fail = tail, ask, on_answer, on_fail
        self.queue: queue.Queue[Asked] = queue.Queue(maxsize)
        threading.Thread(target=self._run, name="model-record", daemon=True).start()

    def submit(self, asked: Asked) -> None:
        try:
            self.queue.put_nowait(asked)
        except queue.Full:
            self.on_fail("queue_full", asked)

    def _run(self) -> None:
        while True:
            asked = self.queue.get()
            try:
                self.judge(asked)
            except Exception as e:      # 어떤 실패도 스레드를 죽이지 않는다
                self.on_fail(repr(e), asked)
            finally:
                self.queue.task_done()

    def judge(self, a: Asked) -> None:
        # 컨테이너를 가리지 않는다: 저장소 · 권한 오류는 trainer가 아니라 ckpt-init · ckpt-sidecar에 찍힌다
        pods = re.escape(f"job-{a.job_id}-g{a.generation:04d}-") + ".+"
        query = f'{{k8s_cluster_name="{_q(a.cluster)}", k8s_namespace_name="training", k8s_pod_name=~"{_q(pods)}"}}'
        raw = self.tail(query, a.ts - LOG_BEFORE, a.ts + LOG_AFTER, TAIL_LINES)
        lines = list(dict.fromkeys(normalize(line) for line in raw if line.strip()))    # 같은 줄은 한 번만, 순서는 그대로
        if not lines:
            self.on_fail("no_lines", a)
            return
        model, results = self.ask(lines)
        if len(results) != len(lines) or any(category not in CATEGORIES for category, _ in results):
            raise ValueError("모델 응답이 약속과 다르다")
        category, confidence, line = pick(lines, results)
        self.on_answer(Answer(a, model[:64], category, confidence, line and line[:LINE_CHARS], len(lines)))


def _q(value: str) -> str:
    """LogQL 문자열 안에 넣을 값. 역슬래시와 큰따옴표를 막는다."""
    return value.replace("\\", "\\\\").replace('"', '\\"')
