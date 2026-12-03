"""ADR-45 전처리 1단계 (2026-12-03): 받은 글(raw/)을 「글 하나 = 한 줄」로 모으고, 글마다 오류 후보 줄을 뽑는다.

라벨은 여기서 안 붙인다. 다음 단계(라벨)가 읽을 수 있게 글을 줄인 것이 work/posts.jsonl 이다.
  - 형식 통일: GitHub(마크다운) · 포럼 · Stack Overflow(HTML → 글자)
  - 후보 줄: 로그처럼 생긴 줄 중 오류 낱말이 든 것. 코드 블록이 있는 글은 블록 안의 줄만
  - 줄은 Monitoring classifier의 normalize()를 거친 모양으로 중복을 없앤다(원문 줄도 같이 둔다)
  - 걸러 내는 것은 표시만 한다(skip 사유). 실제로 빼는 것은 라벨 단계에서
실행: python3 -I prep_posts.py   → work/posts.jsonl · work/prep-stats.txt   (원문이 들어 있어 레포에 올리지 않는다)
"""
import collections
import html
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "classifier"))
from classifier.normalize import normalize  # noqa: E402

RAW, WORK = os.path.join(HERE, "raw"), os.path.join(HERE, "work")
os.makedirs(WORK, exist_ok=True)

# 오류 낱말: 넓게 잡는다(어느 클래스인지는 라벨 단계가 정한다)
ERR = re.compile(
    r"NCCL WARN|NCCL error|ncclSystemError|ncclRemoteError|ncclInternalError|ncclUnhandledCudaError|ncclInvalidUsage|"
    r"ProcessGroupNCCL|TCPStore|socket\.cpp|NET/|Watchdog|DistNetworkError|DistStoreError|DistBackendError|"
    r"botocore|boto3\.exceptions|An error occurred \(|Could not connect to the endpoint|Unable to locate credentials|"
    r"S3UploadFailedError|upload failed|download failed|fatal error|"
    r"\b[A-Za-z_.]*(?:Error|Exception)\b[:(]|exitcode|SIG(?:KILL|SEGV|ABRT|TERM|BUS)|CUDA out of memory|CUDA error|"
    r"Segmentation fault|\bKilled\b|[Cc]onnection (?:refused|reset|timed out|closed|aborted)|[Tt]imed out|[Tt]imeout|"
    r"No route to host|Broken pipe|unreachable|name resolution|Name or service not known|Too many open files|No space left")
# 로그가 아니라 소스 코드 · 명령 · 설정으로 보이는 줄
CODE = re.compile(r'^\s*(?:File "|raise |except |try:|def |class |import |from \S+ import |return |if |for |with |print\(|logger\.|'
                  r'self\.|#|//|\$ |>>> |pip |conda |export |[\w.]+ = )|^\s*[\w.\[\]"\']+\s*=\s*[\w.]+\(')
# 우리 환경(TCP 소켓 · CUDA · 실제 AWS)과 다른 쪽: 후보 줄에 이 낱말이 있을 때만 표시한다
# (글 전체로 보면 환경 정보 덤프의 「ROCM used to build PyTorch: N/A」 같은 줄에 걸린다)
STACK = {"ib": re.compile(r"NET/IB|mlx[45]_|ibv_|InfiniBand|\bRoCE\b"), "rocm": re.compile(r"\brccl\b|\bhip[A-Z]|MIOpen"),
         "local-s3": re.compile(r"localstack|minio|https?://(?:localhost|127\.0\.0\.1|0\.0\.0\.0)", re.I),
         "windows": re.compile(r"[A-Z]:\\\\?Users|Windows fatal exception|WinError"), "mpi": re.compile(r"\bmpirun\b|Open MPI|horovod|\bORTE\b")}
# 본문 문장 안에 따옴표로 붙여 넣은 오류(Stack Overflow에 많다): 코드 블록 밖이어도 이 낱말부터 줄 끝까지는 후보로 본다
STRONG = re.compile(r"(?:[\w.]*botocore\.exceptions\.|[\w.]*boto3\.exceptions\.|An error occurred \(|Could not connect to the endpoint URL|"
                    r"\S+ \[\d+\] NCCL WARN|\[rank\d+\]:|RuntimeError: NCCL error).*")
# 오류가 아닌 줄: aws-cli --debug 덤프
NOISE = re.compile(r" - DEBUG - | DEBUG:|^DEBUG ")


def html_to_text(h: str):
    """(글자, 코드 블록 안의 줄 집합). <pre> 안은 코드 블록으로 본다."""
    code = set()
    for m in re.finditer(r"<pre[^>]*>(.*?)</pre>", h, re.S):
        for ln in html.unescape(re.sub(r"<[^>]+>", "", m.group(1))).splitlines():
            code.add(ln.strip())
    t = re.sub(r"<pre[^>]*>", "\n```\n", h)
    t = re.sub(r"</pre>", "\n```\n", t)
    t = re.sub(r"<br\s*/?>|</p>|</li>|</h\d>|</div>|</blockquote>", "\n", t)
    return html.unescape(re.sub(r"<[^>]+>", "", t)), code


def md_code_lines(md: str):
    code, inside = set(), False
    for ln in md.splitlines():
        if ln.strip().startswith("```"):
            inside = not inside
            continue
        if inside or ln.startswith("    "):
            code.add(ln.strip())
    return code


def candidates(text: str, code: set):
    """오류 후보 줄. 코드 블록이 있는 글은 블록 안의 줄만 본다(본문 문장이 오류 낱말을 언급하는 경우를 뺀다)."""
    seen, out = set(), []
    for ln in text.splitlines():
        s = ln.strip().strip("`").strip()
        if not (15 <= len(s) <= 600) or not ERR.search(s) or CODE.search(s) or NOISE.search(s):
            continue
        if code and ln.strip() not in code:
            m = STRONG.search(s)
            if not m:
                continue
            s = m.group(0).strip("\"'`* ")
        n = normalize(s).strip()
        if n in seen:
            continue
        seen.add(n)
        out.append({"raw": s, "norm": n})
    return out


def prose(text: str, cap: int):
    """라벨러가 읽을 본문: 코드 블록은 앞 3줄 · 뒤 3줄만 남긴다."""
    out, block, inside = [], [], False
    for ln in text.splitlines():
        if ln.strip().startswith("```"):
            if inside:
                out += block if len(block) <= 8 else block[:3] + [f"… ({len(block) - 6}줄 생략) …"] + block[-3:]
                block = []
            inside = not inside
            continue
        (block if inside else out).append(ln.rstrip()[:300])
    out += block[:6]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(out)).strip()[:cap]


posts = []
# ── GitHub ──
comments = {}
cpath = os.path.join(RAW, "github", "comments.jsonl")
if os.path.exists(cpath):
    for line in open(cpath, encoding="utf-8"):
        d = json.loads(line)
        comments[d["url"]] = d["comments"]
for it in json.load(open(os.path.join(RAW, "github", "issues.json"), encoding="utf-8")):
    cs = [c for c in comments.get(it["url"], []) if not c["user"].endswith("[bot]")]
    # 해결의 근거는 대개 관리자 댓글과 마지막 댓글에 있다
    keep = [c for c in cs if c["assoc"] in ("MEMBER", "COLLABORATOR", "OWNER", "CONTRIBUTOR")][:4] + cs[-2:]
    uniq = list({id(c): c for c in keep}.values())
    posts.append({"id": "gh:" + it["url"].split("github.com/")[1].replace("/issues/", "#"), "source": "github", "url": it["url"],
                  "title": it["title"], "meta": {"repo": it["repo"], "state": it["state"], "labels": it["labels"], "comments": it["comments"],
                                                 "comments_fetched": it["url"] in comments or not it["comments"]},
                  "_text": it["body"], "_code": md_code_lines(it["body"]),
                  "answers": [f"[{c['assoc']}] " + prose(c["body"], 700) for c in uniq]})
# ── PyTorch 포럼 ──
for t in json.load(open(os.path.join(RAW, "forum", "topics.json"), encoding="utf-8")):
    ps = t.get("posts") or []
    if not ps:
        continue
    text, code = html_to_text(ps[0]["cooked"])
    posts.append({"id": f"forum:{t['id']}", "source": "forum", "url": t["url"], "title": t["title"], "meta": {"replies": len(ps) - 1},
                  "_text": text, "_code": code, "answers": [prose(html_to_text(p["cooked"])[0], 600) for p in ps[1:7]]})
# ── Stack Overflow ──
for q in json.load(open(os.path.join(RAW, "so", "questions.json"), encoding="utf-8")):
    text, code = html_to_text(q["body"])
    ans = [prose(html_to_text(q["accepted_answer"])[0], 1500)] if q.get("accepted_answer") else []
    posts.append({"id": f"so:{q['id']}", "source": "so", "url": q["url"], "title": html.unescape(q["title"]),
                  "meta": {"tags": q["tags"], "score": q["score"], "accepted": bool(ans)}, "_text": text, "_code": code, "answers": ans})

stats = collections.Counter()
with open(os.path.join(WORK, "posts.jsonl"), "w", encoding="utf-8") as f:
    for p in posts:
        text, code = p.pop("_text"), p.pop("_code")
        p["candidates"] = candidates(text, code)
        p["body"] = prose(text, 2500)
        joined = "\n".join(c["raw"] for c in p["candidates"])
        p["stack"] = sorted(k for k, pat in STACK.items() if pat.search(joined))
        labels = " ".join(p["meta"].get("labels", [])).lower()
        p["skip"] = ("no-candidate" if not p["candidates"] else
                     "feature-or-docs" if re.search(r"feature|enhancement|documentation", labels) else "")
        stats[(p["source"], "all")] += 1
        stats[(p["source"], "skip:" + (p["skip"] or "-"))] += 1
        for s in p["stack"]:
            stats[(p["source"], "stack:" + s)] += 1
        if not p["skip"]:
            stats[(p["source"], "candidate-lines")] += len(p["candidates"])
            stats[(p["source"], "with-answer")] += bool(p["answers"])
        f.write(json.dumps(p, ensure_ascii=False) + "\n")
lines = [f"{k[0]:7s} {k[1]:22s} {v}" for k, v in sorted(stats.items())]
open(os.path.join(WORK, "prep-stats.txt"), "w", encoding="utf-8").write("\n".join(lines) + "\n")
print("\n".join(lines))
