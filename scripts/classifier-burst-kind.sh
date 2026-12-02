#!/usr/bin/env bash
# 분류기 동시 다발 시험: 알람이 한꺼번에 몰릴 때 전부 나가는지 · 마지막 건이 얼마나 늦는지 잰다 (GPU-344, docs/classifier.md 8절)
# 사용: scripts/classifier-burst-kind.sh [동시 건수 ...]      기본 1 5 15 30
#   먼저 scripts/classifier-e2e-kind.sh 를 한 번 돌려 kind 환경(clf-e2e)을 만들어 둔다. 이 스크립트는 그 환경을 그대로 쓴다
#   DELAYS="1 2.5" (기본) = 조회가 느릴 때(D)에 넣을 Mimir 응답 지연(초). DELAYS="" 이면 D를 건너뛴다
#
# 왜 재나: 분류기는 알람 하나를 잠금 하나 안에서(조회 → 판정 → Kafka 전달 확인) 처리한다 = 한 번에 한 건.
#          Alertmanager는 사건마다 웹훅을 따로 보내므로 15건이면 요청 15개가 줄을 선다.
# 시나리오
#   A  바로 판정되는 사건: Xid N건 (대상이 서로 다름)            → 요청별 응답 시간 · 전부 published인가
#   B  기다렸다 판정되는 사건: Pod 종료 N건 (작업이 서로 다름)   → 30초 대기 뒤 전부 나가는가 · 보낸 뒤 Kafka 기록까지
#                                                                 · 대기분을 판정하는 동안 새 알람이 막히는 시간
#   C  한 작업의 랭크 셋이 같이 죽음 × 작업 5개 (15건)           → 사건이 작업당 1건인가 (GPU-220 묶기)
#   D  조회가 느릴 때: 분류기와 Mimir 사이에 지연을 넣고 A · B(15건)
#
# 무엇이 진짜이고 무엇이 임시인가 (classifier-e2e-kind.sh와 같다)
#   - 분류기 · Kafka: kind 안의 것. 실제 분류기 · 브로커 · 복구 컨트롤러에는 아무것도 가지 않는다
#   - Mimir: 실제 것을 읽는다(kind 수집 층이 cluster="kind-test"로 보낸 지표). 운영 룰은 eks-(a|b|c)만 본다
# 한계: Alertmanager를 거치지 않는다(웹훅 직접) · Kafka가 브로커 1대라 전달 확인이 운영보다 빠르다 · kind-test 지표가 작아 조회가 빠르다(→ D)
set -euo pipefail
cd "$(dirname "$0")/.."

NAME=clf-e2e
CLUSTER=kind-test
MIMIR=http://172.30.0.35:9009
PORT=18080
WORK="${TMPDIR:-/tmp}/classifier-e2e"
export KUBECONFIG="$WORK/kubeconfig"
PY=classifier/.venv/bin/python
K="kubectl -n monitoring"
SIZES=("$@"); [[ ${#SIZES[@]} -gt 0 ]] || SIZES=(1 5 15 30)
DELAYS="${DELAYS-1 2.5}"
D_SIZE=15                               # D에서 보낼 건수
RUN=$(python3 -c 'import secrets; print(secrets.token_hex(2))')     # 실행마다 다른 작업 · 대상 이름(중복 제거 · 묶기 기억에 안 걸리게)

fail() { echo "   실패: $*" >&2; exit 1; }
step() { echo; echo "== $*"; }
mimir_count() { curl -s -G "$MIMIR/prometheus/api/v1/query" --data-urlencode "query=$1" | python3 -c "import json,sys; r=json.load(sys.stdin)['data']['result']; print(int(float(r[0]['value'][1])) if r else 0)"; }

echo "kind($NAME)의 분류기에만 보낸다. 실제 분류기 · Kafka · 복구 컨트롤러에는 가지 않는다."
[[ -f "$KUBECONFIG" ]] && kind get clusters 2>/dev/null | grep -qx "$NAME" || fail "kind 환경이 없다 → 먼저 scripts/classifier-e2e-kind.sh"
[[ "$(kubectl config current-context)" == "kind-$NAME" ]] || fail "kubeconfig가 kind-$NAME 이 아니다: $(kubectl config current-context)"
[[ -x "$PY" ]] || fail "classifier/.venv 가 없다"

# 포트가 이미 쓰이고 있으면 멈춘다(실제 분류기 port-forward일 수 있다 — 11/24에 시험 알람이 실제로 나간 적이 있다)
forward() {
  if [[ -n "${PF:-}" ]]; then kill "$PF" 2>/dev/null || true; wait "$PF" 2>/dev/null || true; fi
  if lsof -nP -iTCP:"$PORT" -sTCP:LISTEN > /dev/null 2>&1; then
    fail "포트 $PORT 를 다른 프로세스가 쓰고 있다: $(lsof -nP -iTCP:"$PORT" -sTCP:LISTEN | tail -n +2 | head -1)"
  fi
  # 대장 Pod에 바로 붙는다. Service로 가면 절반은 대기 쪽이 받아 대장에게 넘기느라 한 단계가 더 낀다
  local lead; lead=$($K get lease classifier -o jsonpath='{.spec.holderIdentity}')
  $K port-forward "pod/$lead" "$PORT:8080" > "$WORK/port-forward.log" 2>&1 & PF=$!
  for _ in $(seq 1 40); do
    if curl -s -o /dev/null "localhost:$PORT/healthz"; then
      kill -0 "$PF" 2>/dev/null || fail "port-forward가 죽었다($(tail -1 "$WORK/port-forward.log")) — 다른 곳이 응답하고 있다"
      return
    fi
    sleep 0.5
  done
  fail "port-forward"
}
trap '[[ -n "${PF:-}" ]] && kill "$PF" 2>/dev/null || true' EXIT

# 필요한 가짜 학습 Pod 수: B는 건수마다 새 작업, C는 작업 5개 × 랭크 3개, D는 지연 값마다 D_SIZE개
n_b=0; for n in "${SIZES[@]}"; do n_b=$((n_b + n)); done
n_d=0; for _ in $DELAYS; do n_d=$((n_d + D_SIZE)); done
jobs=$((n_b + 5 + n_d)); pods=$((n_b + 15 + n_d))

step "가짜 학습 Pod $pods 개 (작업 $jobs 개, 실행 표시 $RUN)"
# taint가 붙은 워커(E2E 9단계가 지우는 노드)는 뺀다
nodes=($(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o json | python3 -c "import json,sys; print(' '.join(n['metadata']['name'] for n in json.load(sys.stdin)['items'] if not n['spec'].get('taints')))"))
[[ ${#nodes[@]} -ge 1 ]] || fail "Pod를 올릴 워커 노드가 없다"
kubectl create namespace training --dry-run=client -o yaml | kubectl apply -f - > /dev/null
"$PY" - "$RUN" "$n_b" "$n_d" "${nodes[@]}" > "$WORK/burst-pods.yaml" <<'PY'
import sys
run, n_b, n_d, nodes = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4:]
names = [(f"b{run}{i:03d}", 0) for i in range(n_b + n_d)] + [(f"c{run}{i:03d}", r) for i in range(5) for r in range(3)]
for k, (job, rank) in enumerate(names):
    print(f"""---
apiVersion: v1
kind: Pod
metadata:
  name: job-{job}-g0001-w-{rank}-0
  namespace: training
  labels: {{devoops/job-id: {job}, devoops/generation: "1", devoops/burst: "{run}"}}
spec:
  nodeName: {nodes[k % len(nodes)]}
  restartPolicy: Never
  terminationGracePeriodSeconds: 0
  containers:
    - name: trainer
      image: busybox:1.37.0
      command: [sleep, "86400"]
      resources: {{requests: {{cpu: 1m, memory: 4Mi}}}}""")
PY
kubectl apply -f "$WORK/burst-pods.yaml" > /dev/null
echo "   Mimir에 작업 라벨 $pods 개가 1분 전 시각에도 보일 때까지 기다린다 (최대 6분)"
for _ in $(seq 1 72); do
  seen=$(mimir_count "count(kube_pod_labels{cluster=\"$CLUSTER\",label_devoops_job_id=~\"[bc]$RUN.*\"} offset 1m)")
  [[ "$seen" == "$pods" ]] && break
  sleep 5
done
[[ "$seen" == "$pods" ]] || fail "Mimir: 작업 라벨 $seen/$pods"

# 분류기 → Mimir 사이에 지연을 넣는 프록시. 분류기 이미지를 그대로 쓴다(파이썬이 들어 있고 이미 kind에 있다)
proxy() {
  kubectl apply -f - > /dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: slow-mimir, namespace: monitoring, labels: {app: slow-mimir}}
spec:
  terminationGracePeriodSeconds: 0
  containers:
    - name: proxy
      image: classifier:kind
      imagePullPolicy: Never
      env: [{name: DELAY, value: "$1"}, {name: UPSTREAM, value: "$MIMIR"}]
      command: ["python", "-c"]
      args:
        - |
          import os, time, urllib.request, urllib.error
          from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
          class H(BaseHTTPRequestHandler):
              def do_GET(self):
                  time.sleep(float(os.environ["DELAY"]))
                  try:
                      with urllib.request.urlopen(os.environ["UPSTREAM"] + self.path, timeout=10) as r:
                          code, body = r.status, r.read()
                  except urllib.error.HTTPError as e:
                      code, body = e.code, e.read()
                  self.send_response(code); self.send_header("Content-Type", "application/json")
                  self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
              def log_message(self, *a): pass
          ThreadingHTTPServer(("", 9009), H).serve_forever()
---
apiVersion: v1
kind: Service
metadata: {name: slow-mimir, namespace: monitoring}
spec: {selector: {app: slow-mimir}, ports: [{port: 9009}]}
YAML
  $K wait --for=condition=ready pod/slow-mimir --timeout=60s > /dev/null
}
use_mimir() {      # 분류기가 볼 Mimir 주소를 바꾸고 다시 띄운다
  $K set env deploy/classifier "MIMIR_URL=$1" > /dev/null
  $K rollout status deploy/classifier --timeout=180s > /dev/null
  sleep 20                              # 대장 선출 + Kafka에서 기억 복원
  forward
}

# 시나리오 하나를 돌리고 결과 한 줄(JSON)을 $WORK/burst-$RUN.jsonl 에 덧붙인다
drive() { "$PY" - "$PORT" "$CLUSTER" "$RUN" "$WORK/burst-$RUN.jsonl" "$@" <<'PY'
import json, statistics, subprocess, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

port, cluster, run, out, scenario, n, first, delay = sys.argv[1:9]
n, first = int(n), int(first)
url = f"http://localhost:{port}/alerts"

def iso(t): return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
def post(labels, ts):
    body = json.dumps({"alerts": [{"status": "firing", "labels": labels, "annotations": {"event_ts": iso(ts)}}]}).encode()
    t0 = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, body, {"Content-Type": "application/json"}), timeout=120) as r:
            got = json.loads(r.read())
    except Exception as e:  # noqa: BLE001
        got = {"error": f"{type(e).__name__}: {e}"[:80]}
    return time.time() - t0, got
def xid(tag, i):
    return {"alertname": "GpuXid", "pipeline": "failover", "signal": "xid", "source": "dmesg", "cluster": cluster,
            "node": f"burst-{run}-{tag}-{i:03d}", "gpu_uuid": f"GPU-{run}{tag}{i:03d}-d5ea-c752-ddf3-c4453e44d3f7", "xid": "79"}
def pod_exit(job, rank=0):
    # node 라벨은 알람에 실려 오는 값. 작업은 분류기가 Pod 이름으로 Mimir에서 찾는다
    return {"alertname": "TrainerExited", "pipeline": "failover", "signal": "pod_exit", "cluster": cluster,
            "node": "clf-e2e-worker", "pod": f"job-{job}-g0001-w-{rank}-0", "reason": "Error"}
def burst(alerts):
    """동시에 보낸다. (요청별 응답 시간, 응답별 건수, 보낸 시각, 전체 소요)"""
    t0 = time.time()
    with ThreadPoolExecutor(len(alerts)) as ex:
        res = list(ex.map(lambda a: post(*a), alerts))
    wall = time.time() - t0
    counts = {}
    for _, got in res:
        for k, v in got.items():
            counts[k] = counts.get(k, 0) + (v if isinstance(v, int) else 1)
    return [s for s, _ in res], counts, t0, wall
def published(prefix):
    """kind Kafka의 gpu.fault에서 이번 시나리오 사건만. [(Kafka 기록 시각(초), 사건)]"""
    p = subprocess.run(["kubectl", "-n", "monitoring", "exec", "deploy/kafka", "--", "/opt/kafka/bin/kafka-console-consumer.sh",
                        "--bootstrap-server", "localhost:9092", "--topic", "gpu.fault", "--from-beginning", "--timeout-ms", "5000",
                        "--property", "print.timestamp=true"], capture_output=True, text=True)
    rows = []
    for line in p.stdout.splitlines():
        if "\t" not in line:
            continue
        ts, value = line.split("\t", 1)
        e = json.loads(value)["payload"]
        if (e.get("job_id") or "").startswith(prefix) or (e.get("node") or "").startswith(prefix):
            rows.append((int(ts.split(":")[1]) / 1000, e))
    return rows
def stats(xs):
    xs = sorted(xs)
    return {"min": round(xs[0], 2), "median": round(statistics.median(xs), 2), "max": round(xs[-1], 2)} if xs else {}

row = {"scenario": scenario, "n": n, "mimir_delay_s": float(delay), "at": iso(time.time())}
now = time.time()
if scenario == "A":
    tag = f"{int(now) % 100000:05d}"
    secs, counts, t0, wall = burst([(xid(tag, i), now - 20) for i in range(n)])
    time.sleep(2)
    events = published(f"burst-{run}-{tag}-")
    row.update(sent=n, responses=counts, response_s=stats(secs), wall_s=round(wall, 2), over_10s=sum(s > 10 for s in secs),
               events=len(events), no_job=sum(e.get("job_id") is None for _, e in events),
               actions=sorted({e["suggested_action"] for _, e in events}))
else:
    if scenario == "B":
        alerts = [(pod_exit(f"b{run}{first + i:03d}"), now) for i in range(n)]
        expect, prefix = n, f"b{run}"
        mine = {f"b{run}{first + i:03d}" for i in range(n)}
    else:   # C: 작업 5개 × 랭크 3개
        alerts = [(pod_exit(f"c{run}{j:03d}", r), now) for j in range(5) for r in range(3)]
        expect, prefix = 5, f"c{run}"
        mine = {f"c{run}{j:03d}" for j in range(5)}
    secs, counts, t0, wall = burst(alerts)
    # 대기(신호 시각 + 30초)가 끝나 분류기가 밀린 것을 판정하는 순간에 새 알람을 하나 넣어 얼마나 막히는지 본다
    time.sleep(max(0, now + 30.3 - time.time()))
    probe_s, probe = post(xid(f"p{int(now) % 10000:04d}", 0), time.time() - 20)
    events, deadline = [], time.time() + 150
    while time.time() < deadline:
        events = [(ts, e) for ts, e in published(prefix) if e["job_id"] in mine]
        if len({e["job_id"] for _, e in events}) >= expect:
            time.sleep(8)                                   # 뒤늦게 더 나오는 것(중복 사건)이 있는지
            events = [(ts, e) for ts, e in published(prefix) if e["job_id"] in mine]
            break
    lag = [ts - t0 for ts, _ in events]
    row.update(sent=len(alerts), responses=counts, response_s=stats(secs), wall_s=round(wall, 2), expect_events=expect,
               events=len(events), jobs_with_event=len({e["job_id"] for _, e in events}),
               sent_to_kafka_s=stats(lag), probe_during_flush_s=round(probe_s, 2), probe=probe,
               actions=sorted({e["suggested_action"] for _, e in events}))
open(out, "a", encoding="utf-8").write(json.dumps(row, ensure_ascii=False) + "\n")
print("   " + json.dumps(row, ensure_ascii=False))
PY
}

forward
: > "$WORK/burst-$RUN.jsonl"

step "A. 바로 판정되는 사건 (Xid, 서로 다른 대상)"
for n in "${SIZES[@]}"; do drive A "$n" 0 0; done

step "B. 기다렸다 판정되는 사건 (Pod 종료, 서로 다른 작업) — 건수마다 약 1분"
first=0
for n in "${SIZES[@]}"; do drive B "$n" "$first" 0; first=$((first + n)); done

step "C. 한 작업의 랭크 셋이 같이 죽음 × 작업 5개"
drive C 15 0 0

if [[ -n "$DELAYS" ]]; then
  for d in $DELAYS; do
    step "D. 조회가 느릴 때: Mimir 응답 지연 ${d}초 (분류기의 조회 제한은 3초)"
    $K delete pod slow-mimir --ignore-not-found --wait=true > /dev/null     # 지연 값은 Pod를 새로 띄워야 바뀐다
    proxy "$d"
    use_mimir "http://slow-mimir:9009"
    drive A "$D_SIZE" 0 "$d"
    drive B "$D_SIZE" "$first" "$d"; first=$((first + D_SIZE))
  done
  step "분류기를 원래 Mimir 주소로 되돌린다"
  use_mimir "$MIMIR"
  $K delete pod/slow-mimir svc/slow-mimir --wait=false > /dev/null
fi

step "치우기: 이번 실행의 가짜 Pod"
kubectl -n training delete pod -l "devoops/burst=$RUN" --wait=false > /dev/null

step "결과 ($WORK/burst-$RUN.jsonl)"
"$PY" - "$WORK/burst-$RUN.jsonl" <<'PY'
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8")]
print("   시나리오  건수  조회지연  사건(기대)  응답 최소/중앙/최대(초)   전체(초)  10초↑  보냄→Kafka 최대  대기 판정 중 새 알람")
for r in rows:
    rs = r.get("response_s", {})
    print(f"   {r['scenario']:^8}  {r['sent']:>4}  {r['mimir_delay_s']:>6}초  {r['events']:>3}({r.get('expect_events', r['sent']):>3})   "
          f"{rs.get('min', '-'):>5} / {rs.get('median', '-'):>5} / {rs.get('max', '-'):>5}      {r['wall_s']:>6}  "
          f"{r.get('over_10s', '-'):>4}   {r.get('sent_to_kafka_s', {}).get('max', '-'):>10}      {r.get('probe_during_flush_s', '-')}")
PY
