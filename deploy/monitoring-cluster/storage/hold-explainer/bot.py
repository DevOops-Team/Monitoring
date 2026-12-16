"""RecoveryHold 알림에 한글 설명 · 확인 명령을 스레드 답글로 단다 (GPU-432). 표준 라이브러리만 쓴다.

Alertmanager 웹훅(POST /alerts) → Loki에서 컨트롤러의 HOLD 전이 로그로 사건 ID 찾기 → reasons.py로 글 만들기
→ Slack에서 방금 올라온 그 알림을 찾아 스레드에 답글(못 찾으면 일반 메시지).
복구 경로 밖이다: 이 봇이 죽어도 원래 알림과 복구는 그대로다. 조회만 하고 아무것도 바꾸지 않는다.
"""
import json
import os
import queue
import re
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import reasons

TRANSITION_QUERY = '{k8s_cluster_name="onprem-manager", service_name="controller"} |= "recovery-transition" |= "%s"'
# 라벨 값은 사람이 복사해 돌릴 명령과 LogQL에 들어간다 → 이 모양이 아니면 없는 값으로 본다
SAFE_ID = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_:-]{0,79}")  # 하이픈으로 시작하면 명령의 옵션으로 읽힌다
SAFE_REASON = re.compile(r"[a-z_]{1,64}")


def safe(pattern, value):
    return value if isinstance(value, str) and pattern.fullmatch(value) else None


def log(event, **fields):
    print(json.dumps(dict(event=event, **fields), ensure_ascii=False), flush=True)


def wanted(alert):
    return alert.get("status") == "firing" and alert.get("labels", {}).get("alertname") == "RecoveryHold"


def render(reason, job_id, event_id, summary=None):
    """답글 본문(Slack mrkdwn). summary를 주면 원글 없이도 읽히게 첫 줄에 붙인다."""
    ids = [f"사유 `{reason}`"]
    if job_id:
        ids.append(f"작업 `{job_id}`")
    if event_id:
        ids.append(f"사건 `{event_id}`")
    lines = []
    if summary:
        lines.append(f"*자동 복구 보류 설명* · {summary}")
    lines += ["*무슨 일인가*", reasons.explain(reason), " · ".join(ids)]
    found = reasons.commands(reason, {"job_id": job_id, "event_id": event_id})
    if found:
        lines.append("*확인할 것*")
    for name, where, command in found:
        lines.append(f"• {name} ({where})\n```{command}```")
    return "\n".join(lines)


class Bot:
    def __init__(self, loki_url, slack_url, token_file, channel, tries=6, interval=10):
        self.loki_url, self.slack_url = loki_url.rstrip("/"), slack_url.rstrip("/")
        self.token_file, self.channel = token_file, channel
        self.tries, self.interval = tries, interval
        self.seen = {}  # (작업, 사유, 시작 시각) → 처리한 때. 같은 알람은 한 번만

    def _get(self, url, headers=None):
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}), timeout=10) as r:
            return json.load(r)

    def _slack(self, method, params=None, body=None):
        with open(self.token_file, encoding="utf-8") as f:
            headers = {"Authorization": "Bearer " + f.read().strip()}
        url = f"{self.slack_url}/{method}"
        if params:
            url += "?" + urllib.parse.urlencode(params)
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json; charset=utf-8"
        with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=headers), timeout=10) as r:
            answer = json.load(r)
        if not answer.get("ok"):
            raise RuntimeError(f"slack {method}: {answer.get('error')}")
        return answer

    def find_event_id(self, job_id, reason):
        """컨트롤러의 HOLD 전이 로그(최근 15분)에서 그 작업 · 사유의 가장 최근 사건 ID."""
        if not job_id:
            return None
        now = time.time()
        params = dict(query=TRANSITION_QUERY % job_id, start=int((now - 900) * 1e9), end=int(now * 1e9),
                      limit=50, direction="backward")
        try:
            result = self._get(f"{self.loki_url}/loki/api/v1/query_range?" + urllib.parse.urlencode(params))
            entries = sorted((v for s in result["data"]["result"] for v in s["values"]), reverse=True)
            for _, line in entries:
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if (record.get("job_id"), record.get("reason_code"), record.get("state")) == (job_id, reason, "HOLD"):
                    return safe(SAFE_ID, record.get("event_id"))
        except Exception as e:  # Loki가 안 되면 사건 ID 없이 답글을 단다
            log("loki.failed", job_id=job_id, error=str(e))
        return None

    def find_parent(self, summary):
        """방금 올라온 알림 메시지의 ts. Alertmanager가 같은 때 보내므로 조금 기다리며 찾는다."""
        for attempt in range(self.tries):
            if attempt:
                time.sleep(self.interval)
            history = self._slack("conversations.history",
                                  params=dict(channel=self.channel, oldest=f"{time.time() - 180:.0f}", limit=50))
            for message in history.get("messages", []):
                texts = [message.get("text", "")]
                for attachment in message.get("attachments", []):
                    texts += [attachment.get("text", ""), attachment.get("fallback", "")]
                if any(summary in t for t in texts):
                    return message["ts"]
        return None

    def handle(self, alert):
        labels = alert.get("labels") if isinstance(alert.get("labels"), dict) else {}
        job_id = safe(SAFE_ID, labels.get("job_id")) or ""
        reason = safe(SAFE_REASON, labels.get("reason")) or "other"
        # 걸러 내기 전 값으로(서로 다른 알람이 한 칸에 겹치지 않게), 문자열로 바꿔서(문자열이 아닌 값이 와도 되게)
        key = json.dumps([labels.get("job_id"), labels.get("reason"), alert.get("startsAt")], default=str)
        annotations = alert.get("annotations") if isinstance(alert.get("annotations"), dict) else {}
        summary = annotations.get("summary").strip() if isinstance(annotations.get("summary"), str) else ""
        if key in self.seen:
            return
        self.seen[key] = time.time()
        if len(self.seen) > 1000:
            self.seen.pop(min(self.seen, key=self.seen.get))
        event_id = self.find_event_id(job_id, reason)
        try:
            parent = self.find_parent(summary) if summary else None
            body = dict(channel=self.channel, text=render(reason, job_id, event_id, None if parent else summary))
            if parent:
                body["thread_ts"] = parent
            self._slack("chat.postMessage", body=body)
            log("reply.posted", job_id=job_id, reason=reason, event_id=event_id, threaded=bool(parent))
        except Exception as e:  # 토큰 없음 · Slack 오류: 원래 알림은 이미 갔으므로 기록만 한다
            log("reply.failed", job_id=job_id, reason=reason, error=str(e))


def serve(bot, port):
    alerts = queue.Queue()

    def work():
        while True:
            try:
                bot.handle(alerts.get())
            except Exception as e:  # 한 건이 잘못돼도 처리 스레드는 살아 있어야 한다
                log("handle.failed", error=str(e))

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()

        def do_POST(self):
            # 바로 200을 돌려준다: 원글을 찾느라 기다리는 동안 Alertmanager가 재전송하지 않게
            try:
                payload = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
                for alert in payload.get("alerts", []):
                    if wanted(alert):
                        alerts.put(alert)
                self.send_response(200)
            except ValueError:
                self.send_response(400)
            self.end_headers()

        def log_message(self, *args):
            pass

    threading.Thread(target=work, daemon=True).start()
    ThreadingHTTPServer(("", port), Handler).serve_forever()


if __name__ == "__main__":
    if not os.environ.get("SLACK_CHANNEL_ID"):
        sys.exit("SLACK_CHANNEL_ID 필요")
    serve(Bot(loki_url=os.environ.get("LOKI_URL", "http://loki.monitoring.svc:3100"),
              slack_url=os.environ.get("SLACK_API_URL", "https://slack.com/api"),
              token_file=os.environ.get("SLACK_TOKEN_FILE", "/run/secrets/slack_bot_token"),
              channel=os.environ["SLACK_CHANNEL_ID"]),
          int(os.environ.get("PORT", "8080")))
