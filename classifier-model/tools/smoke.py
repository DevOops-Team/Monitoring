"""이미지 점검(CI): 실제 모델을 올려 클래스마다 뻔한 줄 하나씩 맞히는지 본다.

가중치 · 토크나이저 · 클래스 순서가 어긋나면 여기서 틀린다. 정답률을 재는 것은 score.py다.
실행(이미지 안, /app에서): python /tools/smoke.py
"""
import os

from model_server.app import load_predictor

CASES = [
    ("infra", "botocore.exceptions.NoCredentialsError: Unable to locate credentials"),
    ("app", "ModuleNotFoundError: No module named 'foo'"),
    ("network", "socketStartConnect: Connect to <IP><PORT> failed : Connection refused"),
    ("none", '{"event": "train.step", "step": 100, "loss": 2.31}'),
]

got = [c for c, _ in load_predictor(os.environ.get("MODEL_DIR", "/model"))([line for _, line in CASES])]
assert got == [want for want, _ in CASES], got
print("ok", got)
