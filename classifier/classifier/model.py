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
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable

from .normalize import normalize

TAIL_LINES = 60     # 모델에 보내는 줄 수(겹치는 줄을 뺀 뒤 끝에서부터). 모델 서버가 한 번에 받는 64줄 안쪽
# Loki에서 읽는 줄 수. 보내는 줄 수보다 넉넉히 읽는다: torchrun은 랭크마다 같은 종료 요약을 30줄쯤 남겨서,
# 끝 60줄만 읽으면 요약으로 다 차고 그 앞의 원인 줄(예외 · 메모리 부족)이 빠진다(12/08 주입 3건에서 모델이 원인 줄을 못 받았다)
READ_LINES = 400
# 읽을 때 Loki가 줄을 이 길이로 잘라서 준다. 학습 코드는 사용자 것이라 한 줄이 Loki 한도(256KB)까지 길 수 있고,
# 그런 줄 400개를 그대로 받으면 분류기 메모리 한도(256Mi)를 넘길 수 있다. 원인 줄은 이보다 짧다(CUDA 메모리 부족 줄 약 400자)
READ_CHARS = 2000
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
ASKING = "asking"   # answer()의 답: 아직 묻는 중이다
KEEP_SECONDS = 3600 # 미리 물은 답을 기억하는 시간. 같은 작업 · 세대의 종료 신호는 수 분 안에 다 온다


# 줄 밖의 단서(12/07, 원인을 아는 주입 작업 31개의 실제 로그로 확인 — docs/classifier.md 5.2절):
#   종료 코드에 -9가 있다 → 누가 죽였다(9건 전부) / 전부 -6이고 오래 멈췄다 죽었다 → 통신이 조용히 막혔다(3건 전부)
#   전부 1 → 프로그램이 스스로 예외로 죽었다(8건). 그 밖은 모른다
FAILED_LINE = "failed (exitcode"            # torchrun이 자기 학습 프로세스가 죽었을 때 남기는 줄(enrich.py와 같다)
PROGRESS_LINE = '"event": "progress.sent"'  # 사이드카가 30초마다 남기는 진행 줄. step과 자기 시각이 들어 있다
SIDECAR = "ckpt-sidecar"                    # 진행 줄을 남기는 컨테이너(플랫폼 이미지)
STALL_BEFORE = timedelta(minutes=20)        # 멈춘 시간을 재려고 진행 줄을 읽는 창. 통신 버리기는 10 ~ 15분 멈췄다 죽는다
STALLED_SECONDS = 300                       # step이 이보다 오래 안 오른 구간이 있고 죽었으면 「오래 멈췄다」. 실측: 강제 종료 1 ~ 28초, 통신 버리기 589 ~ 889초
KILLED, NETWORK, EXCEPTION, UNKNOWN = "killed", "network", "exception", "unknown"
CLUES = frozenset({KILLED, NETWORK, EXCEPTION, UNKNOWN})

# (LogQL, 시작, 끝, 줄 수) → 그 구간의 마지막 줄들(시간순)의 (Pod 이름, 줄)
Tail = Callable[[str, datetime, datetime, int], "list[tuple[str, str]]"]
# 정규화한 줄들 → (모델 버전, 줄마다 (category, 확신도))
Ask = Callable[[list[str]], "tuple[str, list[tuple[str, float]]]"]


def loki_tail(base_url: str, timeout: float = 3.0) -> Tail:
    url = base_url.rstrip("/") + "/loki/api/v1/query_range"

    def tail(query: str, start: datetime, end: datetime, limit: int) -> list[tuple[str, str]]:
        params = {"query": query, "start": f"{start.timestamp():.0f}", "end": f"{end.timestamp():.0f}",
                  "direction": "backward", "limit": str(limit)}
        with urllib.request.urlopen(f"{url}?{urllib.parse.urlencode(params)}", timeout=timeout) as r:
            body = json.load(r)
        if body.get("status") != "success":
            raise RuntimeError(f"Loki: {body.get('error')}")
        lines = sorted((int(ts), stream["stream"].get("k8s_pod_name", ""), line)
                       for stream in body["data"]["result"] for ts, line in stream["values"])
        return [(pod, line) for _, pod, line in lines[-limit:]]

    return tail


def http_ask(base_url: str, timeout: float = 30.0) -> Ask:
    # 30초: 실제 작업의 50줄에 9.5초가 걸렸다(12/07, CPU). 5초로는 실제 사건마다 시간 초과였다. 별도 스레드라 발행은 기다리지 않는다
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


def exit_codes(failed: list[tuple[str, str]]) -> dict[int, int]:
    """실패 줄들 → 랭크별 종료 코드(랭크마다 처음 찍힌 것). 랭크는 Pod 이름 끝의 번호(…-workers-0-<랭크>-xxxxx)."""
    codes: dict[int, int] = {}
    for pod, line in failed:
        rank, code = re.search(r"-workers-\d+-(\d+)", pod), re.search(r"failed \(exitcode: (-?\d+)\)", line)
        if rank and code:
            codes.setdefault(int(rank.group(1)), int(code.group(1)))
    return codes


def stalled_seconds(progress: list[tuple[str, str]], until: datetime) -> float | None:
    """진행 줄들 → step이 안 오른 가장 긴 구간(초). 마지막으로 오른 때부터 until까지도 한 구간이다. 진행 줄이 없으면 모른다(None).
    「마지막으로 오른 뒤」만 재면 틀린다: 10분 멈췄던 작업이 죽는 순간 step이 한 칸 올라 4초로 읽혔다(12/07 통신 버리기)."""
    points = []
    for _, line in progress:
        try:
            d = json.loads(line)
            ts, step = datetime.fromisoformat(d["ts"].replace("Z", "+00:00")), int(d["step"])
        except (ValueError, KeyError, TypeError):
            continue
        # 줄 안의 시각은 Pod가 적은 값이다. 시간대가 없거나 읽은 창 밖이면 버린다(계산이 죽거나 멈춘 시간이 부풀지 않게)
        if ts.tzinfo is not None and until - STALL_BEFORE <= ts <= until + LOG_AFTER:
            points.append((ts, step))
    if not points:
        return None
    points.sort()
    (last, top), longest = points[0], 0.0
    for ts, step in points[1:]:
        if step > top:
            longest, last, top = max(longest, (ts - last).total_seconds()), ts, step
    return max(longest, (until - last).total_seconds(), 0.0)


def clue(codes: dict[int, int], stalled: float | None) -> str:
    """줄 밖의 단서로 본 답. 모델의 답과 나란히 기록만 한다."""
    values = set(codes.values())
    if -9 in values:
        return KILLED
    if values == {-6} and len(codes) >= 2 and stalled is not None and stalled >= STALLED_SECONDS:
        return NETWORK
    if values == {1}:
        return EXCEPTION
    return UNKNOWN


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
    clue: str = UNKNOWN     # 줄 밖의 단서로 본 답(killed · network · exception · unknown)
    codes: str = ""         # 랭크별 종료 코드 「0:-6 1:-9」
    stalled: float | None = None    # 마지막으로 step이 오른 뒤 신호까지(초)
    ask_seconds: float = 0.0        # 모델 요청에 걸린 시간(초)
    raw_line: str | None = None     # 그 답을 낸 줄의 원본(정규화 전). 사건의 raw.log_line에 싣는다


class Recorder:
    """큐 + 스레드. submit은 기다리지 않는다. 큐가 찼거나 조회 · 요청이 실패하면 on_fail(이유)만 부르고 버린다.
    start로 물은 것은 작업 · 세대마다 한 번만 묻고 답을 기억한다 → answer로 꺼낸다(발행 전에 미리 묻는 길)."""

    def __init__(self, tail: Tail, ask: Ask, on_answer: Callable[[Answer], None],
                 on_fail: Callable[[str, Asked], None], maxsize: int = 100, threads: int = 2):
        self.tail, self.ask, self.on_answer, self.on_fail = tail, ask, on_answer, on_fail
        self.queue: queue.Queue[Asked] = queue.Queue(maxsize)
        # (작업, 세대) → (물은 때, 답). 답 = ASKING(묻는 중) · None(실패) · Answer
        self.asked: dict[tuple[str, int], tuple[float, Answer | str | None]] = {}
        self._lock = threading.Lock()
        # 모델 서버가 둘이라 둘이 같이 묻는다(12/08: 두 사건이 겹치자 하나씩 물어 15 ~ 20초가 걸렸다)
        for _ in range(threads):
            threading.Thread(target=self._run, name="model-record", daemon=True).start()

    def start(self, asked: Asked) -> None:
        """미리 묻는다. 그 작업 · 세대를 이미 물었으면(묻는 중 · 답 있음 · 실패) 다시 묻지 않는다."""
        key, now = (asked.job_id, asked.generation), time.monotonic()
        with self._lock:
            for old in [k for k, (at, _) in self.asked.items() if now - at > KEEP_SECONDS]:
                del self.asked[old]
            if key in self.asked:
                return
            self.asked[key] = (now, ASKING)
        self.submit(asked)

    def answer(self, job_id: str, generation: int) -> Answer | str | None:
        """start로 물은 것의 답. ASKING = 아직 묻는 중, None = 묻지 않았거나 못 받았다."""
        with self._lock:
            return self.asked.get((job_id, generation), (0.0, None))[1]

    def _settle(self, asked: Asked, answer: Answer | None) -> None:
        with self._lock:
            key = (asked.job_id, asked.generation)
            if key in self.asked:       # start로 물은 것만 기억한다
                self.asked[key] = (self.asked[key][0], answer)

    def submit(self, asked: Asked) -> None:
        try:
            self.queue.put_nowait(asked)
        except queue.Full:
            self._settle(asked, None)
            self.on_fail("queue_full", asked)

    def _run(self) -> None:
        while True:
            asked = self.queue.get()
            try:
                self.judge(asked)
            except Exception as e:      # 어떤 실패도 스레드를 죽이지 않는다
                self._settle(asked, None)
                self.on_fail(repr(e), asked)
            finally:
                self.queue.task_done()

    def judge(self, a: Asked) -> None:
        # 컨테이너를 가리지 않는다: 저장소 · 권한 오류는 trainer가 아니라 ckpt-init · ckpt-sidecar에 찍힌다
        pods = re.escape(f"job-{a.job_id}-g{a.generation:04d}-") + ".+"
        query = f'{{k8s_cluster_name="{_q(a.cluster)}", k8s_namespace_name="training", k8s_pod_name=~"{_q(pods)}"}}'
        cut = f"{query} | line_format `{{{{ trunc {READ_CHARS} __line__ }}}}`"
        raw = self.tail(cut, a.ts - LOG_BEFORE, a.ts + LOG_AFTER, READ_LINES)
        # 같은 줄은 한 번만(순서는 그대로), 그 뒤에 끝에서부터 자른다
        originals = {normalize(line): line for _, line in raw if line.strip()}      # 순서는 처음 나온 자리 그대로
        lines = list(originals)[-TAIL_LINES:]
        if not lines:
            self._settle(a, None)
            self.on_fail("no_lines", a)
            return
        started = time.monotonic()
        model, results = self.ask(lines)
        took = time.monotonic() - started
        if len(results) != len(lines) or any(category not in CATEGORIES for category, _ in results):
            raise ValueError("모델 응답이 약속과 다르다")
        category, confidence, line = pick(lines, results)
        codes, stalled = self._clues(a, query)
        answer = Answer(a, model[:64], category, confidence, line and line[:LINE_CHARS], len(lines),
                        clue(codes, stalled), " ".join(f"{r}:{c}" for r, c in sorted(codes.items())), stalled, round(took, 2),
                        line and originals[line][:LINE_CHARS])
        self._settle(a, answer)
        self.on_answer(answer)

    def _clues(self, a: Asked, query: str) -> tuple[dict[int, int], float | None]:
        """종료 코드와 멈춘 시간. 못 읽으면 모르는 값으로 둔다(모델의 답은 그대로 기록한다)."""
        try:
            failed = self.tail(f'{query} |= "{FAILED_LINE}"', a.ts - LOG_BEFORE, a.ts + LOG_AFTER, 20)
            # 진행 줄은 사이드카 것만 읽는다: trainer는 사용자 코드라 같은 모양의 줄을 찍을 수 있다
            sidecar = query[:-1] + f', k8s_container_name="{SIDECAR}"}}'
            progress = self.tail(f"{sidecar} |= `{PROGRESS_LINE}`", a.ts - STALL_BEFORE, a.ts + LOG_AFTER, 200)
        except Exception:
            return {}, None
        return exit_codes(failed), stalled_seconds(progress, a.ts)


def _q(value: str) -> str:
    """LogQL 문자열 안에 넣을 값. 역슬래시와 큰따옴표를 막는다."""
    return value.replace("\\", "\\\\").replace('"', '\\"')
