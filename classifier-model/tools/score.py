"""모델 폴더를 서버 코드로 올려 평가 파일을 채점한다 (ADR-45, GPU-191).

실행(classifier-model/에서): MODEL_DIR=<모델 폴더> python tools/score.py <평가.jsonl> [<평가.jsonl> ...]
  평가 파일 한 줄 = {"text": 정규화된 줄, "label": "app|infra|network|none"}
서버의 /predict를 그대로 거친다 → 학습 뒤 채점한 값과 같아야 한다(다르면 내보내기 · 서버 전처리가 어긋난 것).
"""
import collections
import json
import sys

from fastapi.testclient import TestClient

sys.path.insert(0, ".")
from model_server.app import MAX_LINES, create_app  # noqa: E402

client = TestClient(create_app())
total_hit = total = 0
for path in sys.argv[1:]:
    rows = [json.loads(line) for line in open(path, encoding="utf-8") if line.strip()]
    hit, count = collections.Counter(), collections.Counter()
    for i in range(0, len(rows), MAX_LINES):
        part = rows[i:i + MAX_LINES]
        results = client.post("/predict", json={"lines": [r["text"] for r in part]}).json()["results"]
        for r, got in zip(part, results):
            count[r["label"]] += 1
            hit[r["label"]] += got["category"] == r["label"]
    print(f"{path}: {sum(hit.values())}/{len(rows)}  " + " · ".join(f"{k} {hit[k]}/{count[k]}" for k in sorted(count)))
    total_hit += sum(hit.values())
    total += len(rows)
print(f"합계 {total_hit}/{total}")
