"""ADR-45 데이터 수집 (2026-12-02): GitHub 이슈 · PyTorch 포럼 · Stack Overflow에서 오류 로그가 붙은 글을 받는다.

받기만 한다(라벨 · 전처리는 다음 단계). 원문은 다른 사람의 글이라 lab에만 두고 레포에 올리지 않는다.
  - GitHub: 검색 API, 공식 저장소로 좁힘, 요청 사이 20초 (12/02에 2초 간격으로 12번 부르고 일시 제한에 걸렸다)
  - PyTorch 포럼: Discourse search.json → 주제 JSON, 요청 사이 2.5초
  - Stack Overflow: Stack Exchange API(키 없음, 하루 300회), 글은 CC BY-SA → 쓸 때 출처 표기
실행: python3 collect.py   → raw/{github,forum,so}/*.json, raw/summary.txt
"""
import gzip
import json
import os
import subprocess
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "raw")
for d in ("github", "forum", "so"):
    os.makedirs(os.path.join(RAW, d), exist_ok=True)
LOG = open(os.path.join(RAW, "collect.log"), "a", encoding="utf-8")


def log(*a):
    line = time.strftime("%H:%M:%S ") + " ".join(str(x) for x in a)
    print(line, flush=True)
    LOG.write(line + "\n")
    LOG.flush()


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "log-research", "Accept-Encoding": "gzip"})
    body = urllib.request.urlopen(req, timeout=40).read()
    try:
        body = gzip.decompress(body)
    except OSError:
        pass
    return json.loads(body)


# ── GitHub ──────────────────────────────────────────────────────────────────
NET_REPOS = "repo:pytorch/pytorch repo:NVIDIA/nccl repo:Lightning-AI/pytorch-lightning repo:huggingface/transformers repo:huggingface/accelerate repo:ray-project/ray"
INF_REPOS = "repo:boto/boto3 repo:boto/botocore repo:aws/aws-cli repo:boto/s3transfer repo:fsspec/s3fs repo:aws/aws-sdk-pandas"
GH = [
    ("net", '"NCCL WARN"'), ("net", '"ncclSystemError"'), ("net", '"ncclRemoteError"'), ("net", '"Watchdog caught collective operation timeout"'),
    ("net", '"socketStartConnect"'), ("net", '"unhandled system error" NCCL'), ("net", '"TCPStore" timeout'), ("net", '"NET/Socket"'),
    ("inf", '"Could not connect to the endpoint URL"'), ("inf", '"S3UploadFailedError"'), ("inf", '"ReadTimeoutError"'),
    ("inf", '"Unable to locate credentials"'), ("inf", '"SlowDown"'), ("inf", '"ProvisionedThroughputExceededException"'),
    ("inf", '"ConnectionClosedError"'), ("inf", '"ExpiredToken"'), ("inf", '"ServiceUnavailable"'),
    ("app", '"torch.OutOfMemoryError" DistributedDataParallel'), ("app", '"ChildFailedError" "exitcode: 1"'),
    ("app", '"ChildFailedError" "exitcode: -9"'), ("app", '"RuntimeError" "DistributedDataParallel" "shape"'),
]
REPOS = {"net": NET_REPOS, "inf": INF_REPOS, "app": NET_REPOS}
issues = {}
for i, (kind, q) in enumerate(GH):
    out = subprocess.run(["gh", "api", "-X", "GET", "search/issues", "-f", f"q={q} {REPOS[kind]} is:issue", "-f", "per_page=100"],
                         capture_output=True, text=True)
    try:
        d = json.loads(out.stdout)
        items = d.get("items", [])
    except ValueError:
        d, items = {}, []
    for it in items:
        key = it["html_url"]
        rec = issues.setdefault(key, {"url": key, "repo": it["repository_url"].split("/repos/")[1], "title": it["title"], "state": it["state"],
                                      "labels": [x["name"] for x in it.get("labels", [])], "created": it["created_at"], "comments": it["comments"],
                                      "body": it.get("body") or "", "queries": []})
        rec["queries"].append(f"{kind}:{q}")
    log("github", i + 1, len(GH), kind, q, "total", d.get("total_count"), "got", len(items), (d.get("message") or "")[:80])
    time.sleep(20)
json.dump(list(issues.values()), open(os.path.join(RAW, "github", "issues.json"), "w", encoding="utf-8"), ensure_ascii=False)
log("github done", len(issues))

# ── PyTorch 포럼 ─────────────────────────────────────────────────────────────
FORUM = ['"NCCL WARN"', '"Watchdog caught collective operation timeout"', '"ncclSystemError"', '"ncclRemoteError"', '"socketStartConnect"',
         '"unhandled system error" NCCL', '"ChildFailedError"', '"NCCL error" DistributedDataParallel timeout']
topics = {}
for q in FORUM:
    for page in (1, 2):
        try:
            d = get("https://discuss.pytorch.org/search.json?" + urllib.parse.urlencode({"q": q, "page": page}))
        except Exception as e:  # noqa: BLE001
            log("forum search ERR", q, page, str(e)[:80])
            break
        for t in d.get("topics", []):
            topics.setdefault(t["id"], {"id": t["id"], "title": t["title"], "queries": []})["queries"].append(q)
        log("forum search", q, page, "topics", len(d.get("topics", [])))
        time.sleep(2.5)
        if not d.get("grouped_search_result", {}).get("more_full_page_results"):
            break
got = 0
for tid, rec in list(topics.items())[:220]:
    try:
        d = get(f"https://discuss.pytorch.org/t/{tid}.json")
        posts = d.get("post_stream", {}).get("posts", [])
        rec.update(url=f"https://discuss.pytorch.org/t/{tid}", created=d.get("created_at"), accepted=bool(d.get("accepted_answer")),
                   posts=[{"n": p["post_number"], "accepted": p.get("accepted_answer", False), "cooked": p.get("cooked", "")} for p in posts[:12]])
        got += 1
    except Exception as e:  # noqa: BLE001
        log("forum topic ERR", tid, str(e)[:80])
    time.sleep(2.5)
json.dump(list(topics.values()), open(os.path.join(RAW, "forum", "topics.json"), "w", encoding="utf-8"), ensure_ascii=False)
log("forum done topics", len(topics), "fetched", got)

# ── Stack Overflow ───────────────────────────────────────────────────────────
SO = ['"Could not connect to the endpoint URL"', '"when calling the PutObject operation"', '"ProvisionedThroughputExceededException"',
      '"S3UploadFailedError"', '"Unable to locate credentials" boto3', '"ReadTimeoutError" boto3', '"SlowDown" s3 boto3',
      '"when calling the GetObject operation"', '"ExpiredToken" boto3', '"NCCL" DistributedDataParallel error', '"ChildFailedError"']
questions = {}
for q in SO:
    try:
        d = get("https://api.stackexchange.com/2.3/search/advanced?" + urllib.parse.urlencode(
            {"q": q, "site": "stackoverflow", "pagesize": 100, "order": "desc", "sort": "relevance", "filter": "withbody"}))
    except Exception as e:  # noqa: BLE001
        log("so ERR", q, str(e)[:80])
        time.sleep(5)
        continue
    for it in d.get("items", []):
        rec = questions.setdefault(it["question_id"], {"id": it["question_id"], "url": it["link"], "title": it["title"], "tags": it.get("tags", []),
                                                         "score": it.get("score"), "accepted_answer_id": it.get("accepted_answer_id"),
                                                         "body": it.get("body", ""), "queries": []})
        rec["queries"].append(q)
    log("so", q, "got", len(d.get("items", [])), "quota", d.get("quota_remaining"), "backoff", d.get("backoff"))
    time.sleep(max(2.5, float(d.get("backoff") or 0) + 1))
aids = [str(r["accepted_answer_id"]) for r in questions.values() if r.get("accepted_answer_id")]
answers = {}
for i in range(0, len(aids), 100):
    try:
        d = get("https://api.stackexchange.com/2.3/answers/" + ";".join(aids[i:i + 100]) + "?" + urllib.parse.urlencode(
            {"site": "stackoverflow", "pagesize": 100, "filter": "withbody"}))
        for a in d.get("items", []):
            answers[a["answer_id"]] = a.get("body", "")
        log("so answers", i, len(d.get("items", [])), "quota", d.get("quota_remaining"))
        time.sleep(max(2.5, float(d.get("backoff") or 0) + 1))
    except Exception as e:  # noqa: BLE001
        log("so answers ERR", str(e)[:80])
for r in questions.values():
    r["accepted_answer"] = answers.get(r.get("accepted_answer_id"), "")
json.dump(list(questions.values()), open(os.path.join(RAW, "so", "questions.json"), "w", encoding="utf-8"), ensure_ascii=False)
log("so done questions", len(questions), "with accepted answer", sum(1 for r in questions.values() if r["accepted_answer"]))
log("ALL DONE")
