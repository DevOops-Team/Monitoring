"""스팟 회수 예고를 지표로 낸다 (GPU-219). 표준 라이브러리만 쓴다.

EC2는 스팟 인스턴스를 회수하기 2분 전에 그 인스턴스의 IMDS spot/instance-action에 {"action", "time"}을 올린다(평소엔 404).
5초마다(AWS 권장 주기) 읽어 :9105/metrics로 연다. Agent → Mimir 룰 FailoverSpotNotice → Alertmanager → 분류기.

  spot_interruption_notice_timestamp_seconds     예고를 처음 본 시각. 예고가 있을 때만 나온다(룰의 event_ts)
  spot_interruption_scheduled_timestamp_seconds  AWS가 알려 준 회수 시각. 예고가 있을 때만 나온다
  spot_notice_imds_ok                            마지막 조회가 됐는가(404도 된 것). 0이면 예고를 못 본다
  spot_rebalance_recommendation_timestamp_seconds  AWS가 재조정 권고를 낸 시각. 권고가 있을 때만 나온다

재조정 권고(events/recommendations/rebalance, {"noticeTime"})는 「회수 위험이 높아졌다」는 약한 경고다. 회수 예고와 달리
노드가 내려갈 때까지 계속 남고(몇 시간일 수도 있다), 관리형 노드그룹은 이걸 보고 대체 노드를 띄운 뒤 그 노드를 스스로 비운다.
알람은 만들지 않는다. 분류기가 Pod 종료의 원인을 가릴 때만 본다(docs/classifier.md 2절).
"""
import json
import os
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

IMDS = os.environ.get("IMDS_URL", "http://169.254.169.254")    # 로컬 시험에서만 바꾼다
state = {"ok": None, "first_seen": None, "scheduled": None, "rebalance": None}     # ok: 첫 조회 전 None
rebalance_failed = False    # 권고 조회가 계속 실패하는 동안 처음 한 번만 적으려고


def parse_time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def imds_token():
    req = urllib.request.Request(f"{IMDS}/latest/api/token", method="PUT",
                                 headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"})
    return urllib.request.urlopen(req, timeout=2).read().decode()


def fetch(token, path):
    """있으면 dict, 없으면(404) None."""
    req = urllib.request.Request(f"{IMDS}/latest/meta-data/{path}", headers={"X-aws-ec2-metadata-token": token})
    try:
        return json.load(urllib.request.urlopen(req, timeout=2))
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def poll_rebalance(token):
    """재조정 권고는 덤이다. 실패해도 회수 예고 쪽 상태(imds_ok)를 건드리지 않고, 확인 못 한 권고는 지표에서 뺀다."""
    global rebalance_failed
    try:
        rebalance = fetch(token, "events/recommendations/rebalance")
        if rebalance is None:
            state["rebalance"] = None
        elif state["rebalance"] is None:
            state["rebalance"] = parse_time(rebalance["noticeTime"])
            print(f"rebalance recommendation: {rebalance}", flush=True)
        rebalance_failed = False
    except Exception as e:
        state["rebalance"] = None
        if not rebalance_failed:
            print(f"rebalance read failed: {e!r}", flush=True)
        rebalance_failed = True


def poll():
    while True:
        try:
            token = imds_token()
            notice = fetch(token, "spot/instance-action")
            if notice is None:
                state.update(first_seen=None, scheduled=None)
            elif state["first_seen"] is None:      # 처음 본 시각은 예고가 있는 동안 바꾸지 않는다(분류기 중복 제거 기준)
                state.update(first_seen=time.time())    # 예고부터 올린다. 아래 시각 해석이 실패해도 예고는 나간다
                print(f"spot notice: {notice}", flush=True)
                state["scheduled"] = parse_time(notice["time"])
            state["ok"] = 1
            poll_rebalance(token)
        except Exception as e:      # IMDS가 안 닿아도 죽지 않고 imds_ok 0으로 알린다
            if state["ok"] != 0:    # 계속 실패하는 동안은 처음 한 번만 적는다
                print(f"imds failed: {e!r}", flush=True)
            state["ok"] = 0
        time.sleep(5)


def render():
    lines = ["# TYPE spot_notice_imds_ok gauge", f"spot_notice_imds_ok {state['ok'] or 0}"]
    if state["first_seen"] is not None:
        lines += ["# TYPE spot_interruption_notice_timestamp_seconds gauge",
                  f"spot_interruption_notice_timestamp_seconds {state['first_seen']:.3f}"]
    if state["scheduled"] is not None:
        lines += ["# TYPE spot_interruption_scheduled_timestamp_seconds gauge",
                  f"spot_interruption_scheduled_timestamp_seconds {state['scheduled']:.3f}"]
    if state["rebalance"] is not None:
        lines += ["# TYPE spot_rebalance_recommendation_timestamp_seconds gauge",
                  f"spot_rebalance_recommendation_timestamp_seconds {state['rebalance']:.3f}"]
    return ("\n".join(lines) + "\n").encode()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = render()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):   # 15초마다 긁히는 줄을 로그에 남기지 않는다
        pass


if __name__ == "__main__":
    threading.Thread(target=poll, daemon=True).start()
    ThreadingHTTPServer(("", 9105), Handler).serve_forever()
