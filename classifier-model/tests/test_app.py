"""HTTP 층만 본다(가짜 판정 함수). 실제 모델을 올리는 것은 이미지 점검(CI)에서 본다."""
from fastapi.testclient import TestClient

from model_server.app import MAX_CHARS, MAX_LINES, create_app


def fake(lines):
    return [("network", 0.9) if "Connection" in line else ("none", 0.6) for line in lines]


client = TestClient(create_app(fake))


def test_predict_keeps_order_and_shape():
    r = client.post("/predict", json={"lines": ["step 10 loss 1.2", "Connection reset by peer"]})
    assert r.status_code == 200
    assert r.json() == {"model": "dev", "results": [{"category": "none", "confidence": 0.6},
                                                    {"category": "network", "confidence": 0.9}]}


def test_rejects_empty_and_too_many_lines():
    assert client.post("/predict", json={"lines": []}).status_code == 422
    assert client.post("/predict", json={"lines": ["x"] * (MAX_LINES + 1)}).status_code == 422
    assert client.post("/predict", json={}).status_code == 422


def test_healthz():
    assert client.get("/healthz").json() == {"status": "ok", "model": "dev"}


def test_long_line_is_cut_before_the_model_sees_it():
    seen = []
    c = TestClient(create_app(lambda lines: seen.extend(lines) or [("none", 0.5)] * len(lines)))
    assert c.post("/predict", json={"lines": ["x" * (MAX_CHARS + 500)]}).status_code == 200
    assert len(seen[0]) == MAX_CHARS
