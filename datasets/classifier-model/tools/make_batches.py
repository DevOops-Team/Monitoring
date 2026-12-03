"""ADR-45 전처리 2단계 준비 (2026-12-03): ML 쪽 글(PyTorch · NCCL 이슈, 포럼)을 라벨러가 읽을 묶음 파일로 만든다.

AWS 쪽 글은 줄 기준으로 붙이므로(label_aws.py) 여기 없다. 후보 줄 번호는 work/posts.jsonl의 candidates 순서 그대로다.
실행: python3 -I make_batches.py pilot 100 3     → work/batches/pilot-{1..3}.md (이미 라벨이 있는 글은 건너뛴다)
      python3 -I make_batches.py rest 0 13       → 남은 글 전부를 13묶음으로
"""
import glob
import hashlib
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(HERE, "work")
name, limit, parts = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])


def is_aws(p):
    return p["source"] == "so" or (p["source"] == "github" and p["meta"]["repo"].split("/")[0] in ("boto", "aws", "fsspec"))


done = set()
for f in glob.glob(os.path.join(WORK, "labels", "*.jsonl")):
    for line in open(f, encoding="utf-8"):
        if line.strip():
            done.add(json.loads(line)["id"])
posts = [json.loads(line) for line in open(os.path.join(WORK, "posts.jsonl"), encoding="utf-8")]
todo = [p for p in posts if not p["skip"] and not is_aws(p) and p["id"] not in done]
# 글 ID의 해시 순서: 다시 돌려도 같은 글이 같은 묶음에 간다
todo.sort(key=lambda p: hashlib.md5(p["id"].encode()).hexdigest())
pilot = os.path.join(WORK, "pilot-ids.json")      # 사람이 먼저 읽어 본 글 목록(있을 때만)
first = set(json.load(open(pilot))) if name == "pilot" and os.path.exists(pilot) else set()
todo.sort(key=lambda p: p["id"] not in first)   # 내가 먼저 읽어 본 글을 시범에 넣어 내 판단과 견준다
if limit:
    todo = todo[:limit]

INFO = re.compile(r"NCCL INFO|\[DEBUG\]| DEBUG ")
for k in range(parts):
    chunk = todo[k::parts]
    out = []
    for p in chunk:
        meta = {x: p["meta"][x] for x in ("state", "labels") if x in p["meta"]}
        out.append(f"\n\n######## POST {p['id']}\ntitle: {p['title']}\nmeta: {json.dumps(meta, ensure_ascii=False)}\n\n[BODY]\n{p['body'][:1800]}\n\n[CANDIDATE LINES]")
        shown = [(i, c["norm"]) for i, c in enumerate(p["candidates"]) if not INFO.search(c["norm"])][:40]
        out += [f"{i}: {n[:320]}" for i, n in shown] or ["(none)"]
        out.append("\n[REPLIES]")
        out += [f"- {a[:600]}" for a in p["answers"][:6]] or ["(none)"]
    path = os.path.join(WORK, "batches", f"{name}-{k + 1}.md")
    open(path, "w", encoding="utf-8").write("".join(x if x.startswith("\n\n####") else x + "\n" for x in out))
    print(path, len(chunk), "posts", os.path.getsize(path), "bytes")
