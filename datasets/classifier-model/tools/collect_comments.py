"""ADR-45 데이터 수집 2단계 (2026-12-03): GitHub 이슈의 댓글을 받는다(원인 라벨의 근거 — 해결 댓글 · 닫힌 이유).

issues.json의 댓글 있는 이슈마다 댓글 최대 100개. GraphQL로 이슈 20개씩 한 번에 묻는다(이슈마다 REST로 부르면 한 번에 약 3.5초 → 910건에 50분, 12/03 처음에 그렇게 했다가 바꿈). 요청 사이 2초.
중간에 끊겨도 이어 받는다(이슈마다 한 줄씩 덧붙임). 원문은 lab에만 둔다.
실행: python3 collect_comments.py   → raw/github/comments.jsonl
"""
import json
import os
import subprocess
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "raw", "github", "issues.json")
OUT = os.path.join(HERE, "raw", "github", "comments.jsonl")

done = set()
if os.path.exists(OUT):
    for line in open(OUT, encoding="utf-8"):
        done.add(json.loads(line)["url"])

todo = [i for i in json.load(open(SRC, encoding="utf-8")) if i["comments"] and i["url"] not in done]
print("todo", len(todo), "done", len(done), flush=True)
with open(OUT, "a", encoding="utf-8") as f:
    for k in range(0, len(todo), 20):
        chunk = todo[k:k + 20]
        parts = []
        for j, it in enumerate(chunk):
            owner, name = it["repo"].split("/")
            num = it["url"].rsplit("/", 1)[1]
            parts.append(f'a{j}: repository(owner: "{owner}", name: "{name}") {{ issue(number: {num}) '
                         f'{{ comments(first: 100) {{ nodes {{ author {{ login }} authorAssociation body }} }} }} }}')
        r = subprocess.run(["gh", "api", "graphql", "-f", "query=query { " + " ".join(parts) + " }"], capture_output=True, text=True)
        try:
            data = json.loads(r.stdout)["data"]
        except (ValueError, KeyError):
            print("ERR", k, (r.stdout or r.stderr)[:200], flush=True)
            time.sleep(60)
            continue
        for j, it in enumerate(chunk):
            node = (data.get(f"a{j}") or {}).get("issue")
            if not node:
                print("MISS", it["url"], flush=True)
                continue
            f.write(json.dumps({"url": it["url"], "comments": [
                {"user": (c.get("author") or {}).get("login", ""), "assoc": c.get("authorAssociation", ""), "body": c.get("body") or ""}
                for c in node["comments"]["nodes"]]}, ensure_ascii=False) + "\n")
        f.flush()
        print(k + len(chunk), len(todo), flush=True)
        time.sleep(2)
print("DONE", flush=True)
