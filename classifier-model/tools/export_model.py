"""서비스에서 학습한 체크포인트(DDP · checkpoint.pt)를 서버가 읽는 모델 폴더로 바꾼다 (ADR-45, GPU-191).

실행: python export_model.py <원래 모델 폴더(ModernBERT-base)> <checkpoint.pt> <내보낼 폴더> [클래스,쉼표로]
  클래스는 학습 train.py의 LABELS와 같은 순서로 준다. 안 주면 아래 기본값(v3, 12/07부터 다섯 가지)
  원래 모델 폴더 = 학습 때 올린 것(config.json · tokenizer). 가중치는 체크포인트 것으로 덮어쓴다.
  결과 폴더 = config.json(id2label 포함) · model.safetensors · tokenizer 파일. 이 폴더가 이미지의 /model이 된다.
"""
import sys

import torch
from transformers import AutoModelForSequenceClassification, AutoTokenizer

base, ckpt, out = sys.argv[1:4]
# 학습 train.py와 같은 순서. 바꾸면 저장된 가중치와 안 맞는다. symptom = 원인이 아닌 줄(v3)
LABELS = sys.argv[4].split(",") if len(sys.argv) > 4 else ["app", "infra", "network", "none", "symptom"]
model = AutoModelForSequenceClassification.from_pretrained(
    base, local_files_only=True, num_labels=len(LABELS), reference_compile=False,
    id2label=dict(enumerate(LABELS)), label2id={name: i for i, name in enumerate(LABELS)})
state = torch.load(ckpt, map_location="cpu", weights_only=True)["model"]
model.load_state_dict({k.removeprefix("module."): v for k, v in state.items()}, strict=True)
model.save_pretrained(out, safe_serialization=True)
AutoTokenizer.from_pretrained(base, local_files_only=True).save_pretrained(out)
print("saved:", out)
