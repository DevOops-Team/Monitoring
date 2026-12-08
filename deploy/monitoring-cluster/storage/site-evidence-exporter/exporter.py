"""VPN 터널 상태와 EKS 노드 인스턴스 상태를 지표로 낸다 (GPU-220). 표준 라이브러리만 쓴다.

왜: EKS 지표가 끊겼을 때 VPN이 끊긴 것인지 EKS가 죽은 것인지 가르려면 VPN을 안 타는 길로 본 근거가 필요하다.
AWS EC2 API(인터넷 경로)를 15초마다 읽어 :9106/metrics로 연다. Agent → Mimir → 분류기가 사이트 신호를 판정할 때 읽는다.
이 조회도 pfSense · 회선은 VPN과 같이 쓴다 → 조회가 실패하면 값은 마지막 것으로 남고 성공 시각만 낡는다(분류기가 낡은 근거는 안 쓴다).

  site_evidence_vpn_tunnels_up / _total            AWS가 본 터널(vgwTelemetry) 중 UP인 수 / 전체. 연결 상태가 available인 것만
  site_evidence_instances_running{eks_cluster}     태그 eks:cluster-name이 붙은 인스턴스 중 running인 수
  site_evidence_instances_impaired{eks_cluster}    그중 상태 검사(system · instance)가 impaired인 수
  site_evidence_last_success_timestamp_seconds{api}  api = vpn | instances. 마지막으로 조회에 성공한 시각

eks_cluster 값은 다른 지표의 cluster와 같은 형식(eks-a)이다: EKS 이름 devoops-prod-eks-a에서 CLUSTER_PREFIX를 뗀다.
라벨 이름이 cluster가 아닌 이유: Agent가 긁는 대상에 cluster="monitoring"을 붙여서 겹친다.
종료된 인스턴스만 남은 클러스터도 running 0으로 낸다(EC2가 종료된 인스턴스를 약 1시간 보여 준다. 그 뒤에는 시계열이 없다).
"""
import hashlib
import hmac
import json
import os
import re
import threading
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REGION = os.environ.get("AWS_REGION", "us-east-2")
CREDENTIALS_URL = os.environ.get("CREDENTIALS_URL", "http://127.0.0.1:9911")   # Roles Anywhere 사이드카(IMDS 모양)
CLUSTER_PREFIX = os.environ.get("CLUSTER_PREFIX", "devoops-prod-")
HOST = f"ec2.{REGION}.amazonaws.com"
INTERVAL = 15
CLUSTER_NAME = re.compile(r"[a-z0-9-]{1,40}")

state = {"vpn": None, "instances": None, "at": {}}     # vpn = (up, total), instances = {cluster: (running, impaired)}
failed = set()      # 계속 실패하는 조회는 처음 한 번만 적으려고


def _get(url, headers=None, method="GET"):
    return urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}, method=method), timeout=3).read().decode()


def credentials():
    """(access key, secret, session token). 로컬 시험에서는 환경 변수의 키를 쓴다."""
    if os.environ.get("AWS_ACCESS_KEY_ID"):
        return os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"], os.environ.get("AWS_SESSION_TOKEN")
    token = _get(f"{CREDENTIALS_URL}/latest/api/token", {"X-aws-ec2-metadata-token-ttl-seconds": "60"}, "PUT")
    base, auth = f"{CREDENTIALS_URL}/latest/meta-data/iam/security-credentials/", {"X-aws-ec2-metadata-token": token}
    c = json.loads(_get(base + _get(base, auth).split()[0], auth))
    return c["AccessKeyId"], c["SecretAccessKey"], c["Token"]


def _sha256(text):
    return hashlib.sha256(text.encode()).hexdigest()


def _hmac(key, text):
    return hmac.new(key, text.encode(), hashlib.sha256).digest()


def ec2(action, params, creds):
    """EC2 Query API 1회(SigV4). 응답 XML의 루트를 이름공간을 뗀 채 돌려준다."""
    key, secret, token = creds
    body = urllib.parse.urlencode({"Action": action, "Version": "2016-11-15", **params})
    amz = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    headers = {"content-type": "application/x-www-form-urlencoded; charset=utf-8", "host": HOST, "x-amz-date": amz}
    if token:
        headers["x-amz-security-token"] = token
    signed = ";".join(sorted(headers))
    canonical = "\n".join(["POST", "/", "", *(f"{k}:{headers[k]}" for k in sorted(headers)), "", signed, _sha256(body)])
    scope = f"{amz[:8]}/{REGION}/ec2/aws4_request"
    signing_key = ("AWS4" + secret).encode()
    for part in (amz[:8], REGION, "ec2", "aws4_request"):
        signing_key = _hmac(signing_key, part)
    signature = _hmac(signing_key, f"AWS4-HMAC-SHA256\n{amz}\n{scope}\n{_sha256(canonical)}").hex()
    headers["authorization"] = f"AWS4-HMAC-SHA256 Credential={key}/{scope}, SignedHeaders={signed}, Signature={signature}"
    req = urllib.request.Request(f"https://{HOST}/", data=body.encode(), headers=headers, method="POST")
    root = ET.fromstring(urllib.request.urlopen(req, timeout=5).read())
    for el in root.iter():
        el.tag = el.tag.split("}")[-1]
    return root


def pages(action, params, creds):
    """nextToken을 따라가며 응답 루트를 하나씩 낸다."""
    token = None
    while True:
        root = ec2(action, {**params, **({"NextToken": token} if token else {})}, creds)
        yield root
        token = root.findtext("nextToken")
        if not token:
            return


def read_vpn(creds):
    """(UP인 터널 수, 전체 터널 수). 지워진 연결은 뺀다."""
    statuses = [t.findtext("status")
                for root in pages("DescribeVpnConnections", {}, creds)
                for c in root.findall("vpnConnectionSet/item") if c.findtext("state") == "available"
                for t in c.findall("vgwTelemetry/item")]
    return statuses.count("UP"), len(statuses)


def read_instances(creds):
    """{cluster: (running 수, 그중 상태 검사 impaired 수)}."""
    cluster_of, running = {}, set()
    for root in pages("DescribeInstances", {"Filter.1.Name": "tag-key", "Filter.1.Value.1": "eks:cluster-name"}, creds):
        for i in root.findall("reservationSet/item/instancesSet/item"):
            tags = {t.findtext("key"): t.findtext("value") for t in i.findall("tagSet/item")}
            cluster = tags["eks:cluster-name"].removeprefix(CLUSTER_PREFIX)
            if not CLUSTER_NAME.fullmatch(cluster):     # 라벨 값으로 그대로 나간다. 이름 모양이 아닌 태그는 세지 않는다
                continue
            cluster_of[i.findtext("instanceId")] = cluster
            if i.findtext("instanceState/name") == "running":
                running.add(i.findtext("instanceId"))
    impaired = {s.findtext("instanceId")
                for root in pages("DescribeInstanceStatus", {}, creds)     # running인 인스턴스만 나온다
                for s in root.findall("instanceStatusSet/item")
                if "impaired" in (s.findtext("systemStatus/status"), s.findtext("instanceStatus/status"))}
    return {c: (sum(1 for i in running if cluster_of[i] == c), sum(1 for i in running & impaired if cluster_of[i] == c))
            for c in set(cluster_of.values())}


def poll():
    while True:
        for api, read in (("vpn", read_vpn), ("instances", read_instances)):
            try:
                state[api] = read(credentials())
                state["at"][api] = time.time()
                failed.discard(api)
            except Exception as e:      # 죽지 않는다. 값은 그대로 두고 성공 시각이 낡게 둔다
                if api not in failed:
                    print(f"{api} read failed: {e!r}", flush=True)
                failed.add(api)
        time.sleep(INTERVAL)


def render():
    lines = []
    if state["vpn"] is not None:
        up, total = state["vpn"]
        lines += ["# TYPE site_evidence_vpn_tunnels_up gauge", f"site_evidence_vpn_tunnels_up {up}",
                  "# TYPE site_evidence_vpn_tunnels_total gauge", f"site_evidence_vpn_tunnels_total {total}"]
    if state["instances"]:
        lines += ["# TYPE site_evidence_instances_running gauge",
                  *(f'site_evidence_instances_running{{eks_cluster="{c}"}} {r}' for c, (r, _) in sorted(state["instances"].items())),
                  "# TYPE site_evidence_instances_impaired gauge",
                  *(f'site_evidence_instances_impaired{{eks_cluster="{c}"}} {i}' for c, (_, i) in sorted(state["instances"].items()))]
    if state["at"]:
        lines += ["# TYPE site_evidence_last_success_timestamp_seconds gauge",
                  *(f'site_evidence_last_success_timestamp_seconds{{api="{a}"}} {t:.3f}' for a, t in sorted(state["at"].items()))]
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
    ThreadingHTTPServer(("", 9106), Handler).serve_forever()
