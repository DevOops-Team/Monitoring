"""분류 모델 서버 (ADR-45, GPU-191).

로그 줄을 받아 원인(category)과 확신도를 돌려준다. 그것만 한다: 알람 · Kafka · Loki를 모른다.
분류기(classifier/)가 Pod 종료 신호를 판정할 때 물어보고, 답은 기록에만 쓴다(조치는 판정 표 그대로).

  POST /predict  {"lines": ["정규화된 로그 줄", ...]}
              →  {"model": "<MODEL_VERSION>", "results": [{"category": "network", "confidence": 0.93}, ...]}
  GET  /healthz  모델을 올렸으면 200

줄은 보내는 쪽이 classifier/normalize.py의 normalize()로 정규화해서 보낸다(학습 데이터와 같은 전처리).
클래스 이름과 순서는 모델 폴더의 config.json(id2label)에서 읽는다.
"""
from __future__ import annotations

import os
from typing import Callable

from fastapi import FastAPI
from pydantic import BaseModel, Field

MAX_LEN = 256      # 학습 때와 같다(train.py). 넘는 토큰은 자른다
MAX_LINES = 64     # 한 요청에 받는 줄 수
MAX_CHARS = 4000   # 줄 하나에서 읽는 글자 수. 256토큰은 이 안에 들어온다 → 토크나이저에 긴 줄을 통째로 넘기지 않는다
BATCH = 16

Predict = Callable[[list[str]], list[tuple[str, float]]]


def load_predictor(model_dir: str) -> Predict:
    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer

    tokenizer = AutoTokenizer.from_pretrained(model_dir, local_files_only=True)
    # reference_compile=False: 이미지에 C 컴파일러가 없다 → torch.compile을 쓰지 않는다
    model = AutoModelForSequenceClassification.from_pretrained(model_dir, local_files_only=True, reference_compile=False)
    model.eval()
    labels = [model.config.id2label[i] for i in range(model.config.num_labels)]

    def predict(lines: list[str]) -> list[tuple[str, float]]:
        out: list[tuple[str, float]] = []
        for i in range(0, len(lines), BATCH):
            enc = tokenizer(lines[i:i + BATCH], truncation=True, max_length=MAX_LEN, padding=True, return_tensors="pt")
            with torch.no_grad():
                prob = model(**enc).logits.softmax(-1)
            out.extend((labels[int(p.argmax())], round(float(p.max()), 4)) for p in prob)
        return out

    return predict


class Request(BaseModel):
    lines: list[str] = Field(min_length=1, max_length=MAX_LINES)


def create_app(predict: Predict | None = None) -> FastAPI:
    """predict를 안 주면 MODEL_DIR의 모델을 올린다(운영). 테스트는 가짜 함수를 넣는다."""
    predict = predict or load_predictor(os.environ.get("MODEL_DIR", "/model"))
    version = os.environ.get("MODEL_VERSION", "dev")
    app = FastAPI(title="classifier-model")

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok", "model": version}

    @app.post("/predict")
    def run(req: Request) -> dict[str, object]:
        return {"model": version,
                "results": [{"category": c, "confidence": p} for c, p in predict([line[:MAX_CHARS] for line in req.lines])]}

    return app
