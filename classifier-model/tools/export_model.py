"""서비스에서 학습한 체크포인트(DDP · checkpoint.pt)를 서버가 읽는 모델 폴더로 바꾼다 (ADR-45, GPU-191).

실행: python export_model.py <원래 모델 폴더(ModernBERT-base)> <checkpoint.pt> <내보낼 폴더>
  원래 모델 폴더 = 학습 때 올린 것(config.json · tokenizer). 가중치는 체크포인트 것으로 덮어쓴다.
  결과 폴더 = config.json(id2label 포함) · model.safetensors · tokenizer 파일. 이 폴더가 이미지의 /model이 된다.
"""
import sys

import torch
from transformers import AutoModelForSequenceClassification, AutoTokenizer

LABELS = ["app", "infra", "network", "none"]     # 학습 train.py와 같은 순서. 바꾸면 저장된 가중치와 안 맞는다

base, ckpt, out = sys.argv[1:4]
model = AutoModelForSequenceClassification.from_pretrained(
    base, local_files_only=True, num_labels=len(LABELS), reference_compile=False,
    id2label=dict(enumerate(LABELS)), label2id={name: i for i, name in enumerate(LABELS)})
state = torch.load(ckpt, map_location="cpu", weights_only=True)["model"]
model.load_state_dict({k.removeprefix("module."): v for k, v in state.items()}, strict=True)
model.save_pretrained(out, safe_serialization=True)
AutoTokenizer.from_pretrained(base, local_files_only=True).save_pretrained(out)
print("saved:", out)
