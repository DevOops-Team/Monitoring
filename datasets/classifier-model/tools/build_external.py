"""ADR-45 전처리 3단계 (2026-12-03): 라벨 결과를 「한 샘플 = 정규화한 한 줄」로 합치고 글 단위 7:3으로 나눈다.

입력: work/posts.jsonl(후보 줄) · work/labels/*.jsonl(ML 쪽 글 라벨, LABELING.md) · work/aws-samples.jsonl(AWS 쪽 줄 라벨)
출력: ../ext-train.jsonl · ext-eval.jsonl · ext-stats.txt · work/label-check.txt(라벨 파일 검사 결과)
  - ML 쪽: cause가 network · infra · app이고 confidence가 confirmed · likely인 글의 cause_lines만 샘플이 된다
  - 나누기: 글 ID의 해시(다시 만들어도 같은 글은 같은 쪽). 한 글의 줄이 학습 · 평가에 갈라져 들어가지 않는다
  - 표시만 하는 것: held_out(11/30 평가 전용 문구) · ambiguous(「상대가 끊었다」류) · ib(InfiniBand) · seen_in_train(평가 줄이 학습에도 글자까지 같게 있음)
    넣을지 뺄지는 학습 스크립트가 정한다. 여기서 지우면 나중에 비교를 못 한다
실행: python3 -I build_external.py
"""
import collections
import glob
import hashlib
import json
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(HERE, "work")
OUT = os.path.dirname(HERE)
# build_dataset.py와 같은 문구
HELD_OUT = re.compile(r"Watchdog caught collective operation timeout|timed out in blocking wait|AccessDenied|\(403\)|Forbidden|SIGKILL|exitcode.*-9")
AMBIGUOUS = re.compile(r"Connection closed by remote peer|ncclRemoteError|unexpected exit of a remote peer|NCCL communicator was aborted|"
                       r"remote process exited or there was a network error|detected by watchdog at work|SIGABRT|exitcode.*-6|"
                       r"Received 15 death signal|got signal: 15|closing signal SIGTERM|Call to recv from")
IB = re.compile(r"NET/IB|mlx[45]_|ibv_|InfiniBand|\\bRoCE\\b")
CAUSES = {"network", "infra", "app", "hw", "unknown", "skip"}

posts = {}
for line in open(os.path.join(WORK, "posts.jsonl"), encoding="utf-8"):
    p = json.loads(line)
    posts[p["id"]] = p

# ── ML 쪽 라벨 파일 검사 ──
labels, problems = {}, []
for f in sorted(glob.glob(os.path.join(WORK, "labels", "*.jsonl"))):
    for n, line in enumerate(open(f, encoding="utf-8"), 1):
        if not line.strip():
            continue
        try:
            d = json.loads(line)
        except ValueError:
            problems.append(f"{os.path.basename(f)}:{n} JSON 아님")
            continue
        p = posts.get(d.get("id"))
        if not p:
            problems.append(f"{os.path.basename(f)}:{n} 없는 글 {d.get('id')}")
            continue
        if d.get("cause") not in CAUSES:
            problems.append(f"{d['id']} cause 값 {d.get('cause')}")
            continue
        for key in ("cause_lines", "symptom_lines"):
            bad = [i for i in d.get(key, []) if not isinstance(i, int) or not 0 <= i < len(p["candidates"])]
            if bad:
                problems.append(f"{d['id']} {key}에 없는 번호 {bad}")
                d[key] = [i for i in d[key] if i not in bad]
        ev = re.sub(r"\s+", " ", d.get("evidence", "")).strip().strip(".…")
        if ev:
            hay = re.sub(r"\s+", " ", p["title"] + " " + p["body"] + " " + " ".join(p["answers"]) + " " + " ".join(c["raw"] for c in p["candidates"]))
            if ev[:60].lower() not in hay.lower():
                problems.append(f"{d['id']} evidence가 글에 없음: {ev[:70]}")
        if d["id"] in labels:
            problems.append(f"{d['id']} 라벨이 두 번")
        labels[d["id"]] = d
open(os.path.join(WORK, "label-check.txt"), "w", encoding="utf-8").write("\n".join(problems) + "\n")


# 공개 레포에 싣기 전에 지우는 값: 글쓴이의 호스트 이름 · 홈 경로 · 계정 번호 · 버킷 이름.
# normalize()는 우리 환경의 이름만 알기 때문에(ip-…, job-…) 남의 호스트 이름은 그대로 남는다.
# NCCL 줄 머리의 호스트는 <HOST>로 바꾸면 우리 줄 모양(<HOST>:56:183 [2] NCCL WARN …)과도 같아진다
SCRUB = [(re.compile(r"^(?:\x1b?\[\d+m ?)?(?!<HOST>)[\w.-]+(:\d+:\d+ \[\d+\])"), r"<HOST>\1"),
         (re.compile(r"/(home|Users)/[\w.-]+"), r"/\1/<USER>"), (re.compile(r"\b\d{12}\b"), "<ACCOUNT>"),
         (re.compile(r"s3://[\w.-]+"), "s3://<BUCKET>")]


def scrub(text: str) -> str:
    for pat, rep in SCRUB:
        text = pat.sub(rep, text)
    return text


def side(post_id: str) -> str:
    return "train" if int(hashlib.md5(post_id.encode()).hexdigest(), 16) % 10 < 7 else "eval"


rows = {"train": [], "eval": []}
symptoms = collections.defaultdict(collections.Counter)      # 증상 줄 → 원인별 글 수
for d in labels.values():
    p = posts[d["id"]]
    if d["cause"] in ("network", "infra", "app"):
        kinds = set()        # 한 글에서 같은 증상은 한 번만 센다
        for i in set(d.get("symptom_lines", [])):
            m = AMBIGUOUS.search(p["candidates"][i]["norm"]) or re.search(r"Watchdog caught|unhandled system error|ChildFailedError|exitcode", p["candidates"][i]["norm"])
            if m:
                kinds.add(m.group(0))
        for k in kinds:
            symptoms[k][d["cause"]] += 1
    if d["cause"] not in ("network", "infra", "app") or d.get("confidence") not in ("confirmed", "likely"):
        continue
    seen = set()
    for i in d.get("cause_lines", []):
        text = scrub(p["candidates"][i]["norm"])[:600]
        if text in seen:
            continue
        seen.add(text)
        rows[side(p["id"])].append({"source": "pod", "text": text, "context": [], "label": d["cause"], "origin": p["source"], "run_id": p["id"],
                                    "url": p["url"], "confidence": d["confidence"], "ib": d.get("env") == "ib" or bool(IB.search(text)),
                                    "held_out": bool(HELD_OUT.search(text)), "ambiguous": bool(AMBIGUOUS.search(text))})
for line in open(os.path.join(WORK, "aws-samples.jsonl"), encoding="utf-8"):
    s = json.loads(line)
    s.update(text=scrub(s["text"]), url=posts[s["run_id"]]["url"], confidence="rule", ib=False, ambiguous=False)
    rows[side(s["run_id"])].append(s)

train_texts = {r["text"] for r in rows["train"]}
for r in rows["eval"]:
    r["seen_in_train"] = r["text"] in train_texts

lines = [f"라벨 파일: 글 {len(labels)}건, 검사에서 걸린 것 {len(problems)}건 (work/label-check.txt)",
         "ML 쪽 cause: " + "  ".join(f"{k}={v}" for k, v in collections.Counter(d["cause"] for d in labels.values()).most_common()),
         "ML 쪽 confidence: " + "  ".join(f"{k}={v}" for k, v in collections.Counter((d["cause"], d.get("confidence")) for d in labels.values()
                                                                                    if d["cause"] in ("network", "infra", "app")).most_common())]
for name in ("train", "eval"):
    with open(os.path.join(OUT, f"ext-{name}.jsonl"), "w", encoding="utf-8") as f:
        for r in rows[name]:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    c = collections.Counter((r["label"], r["origin"]) for r in rows[name])
    lines.append(f"{name}: 줄 {len(rows[name])} · 글 {len({r['run_id'] for r in rows[name]})} · 서로 다른 줄 {len({r['text'] for r in rows[name]})}  "
                 + "  ".join(f"{k[0]}/{k[1]}={v}" for k, v in sorted(c.items())))
    flags = {k: sum(bool(r.get(k)) for r in rows[name]) for k in ("held_out", "ambiguous", "ib", "seen_in_train")}
    lines.append(f"  표시: {flags}")
lines.append("증상 줄이 어떤 원인에서 나왔나(글 수): " + "  ".join(f"[{k}] {dict(v)}" for k, v in sorted(symptoms.items(), key=lambda x: -sum(x[1].values()))[:12]))
open(os.path.join(OUT, "ext-stats.txt"), "w", encoding="utf-8").write("\n".join(lines) + "\n")
print("\n".join(lines))
