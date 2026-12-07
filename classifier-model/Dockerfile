# syntax=docker/dockerfile:1.7
# 분류 모델 서버 (ADR-45, GPU-191). 빌드: docker build -t <이름> classifier-model
# 가중치는 레포에 두지 않는다(599MB). GitHub 릴리스에 첨부한 파일을 받아 /model에 넣고, 체크섬이 다르면 빌드가 실패한다.
#   모델을 바꿀 때: tools/export_model.py로 내보냄 → 새 릴리스(classifier-model-<작업 ID>)에 첨부 → 아래 MODEL_RELEASE와 체크섬 5개를 고침
FROM python:3.12.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

# 폴더를 먼저 만든다: ADD --chmod=644가 폴더까지 만들면 폴더도 644가 돼 uid 1000이 안을 못 읽는다
RUN mkdir /model
ARG MODEL_RELEASE=classifier-model-ac594608
ARG BASE_URL=https://github.com/DevOops-Team/Monitoring/releases/download/${MODEL_RELEASE}
ADD --chmod=644 --checksum=sha256:e20dc32fe38ac155d0a0cf3177cf8100a17814b8016fe97799bb1bc746a2f500 ${BASE_URL}/config.json /model/
ADD --chmod=644 --checksum=sha256:ea97ecdbcc73713039d8d64dbb05e3689495c96657fbd9a18f5bed381be81049 ${BASE_URL}/special_tokens_map.json /model/
ADD --chmod=644 --checksum=sha256:2966a59b9e9cf122279aec1249e22e5bc7ad8430c754e95031b13fd128d4e560 ${BASE_URL}/tokenizer_config.json /model/
ADD --chmod=644 --checksum=sha256:6c8aaa9a542084f2457eab775d4eeb51f92a70c0fd9de28d5edb0ddec3c08d30 ${BASE_URL}/tokenizer.json /model/
ADD --chmod=644 --checksum=sha256:96bccb1679e00113234baf53ab82e11037b3d20de579c83fe19aa79cf127b300 ${BASE_URL}/model.safetensors /model/

COPY model_server/ model_server/

# 응답의 "model" 값. 어느 가중치가 답했는지 기록에 남는다
ENV MODEL_DIR=/model MODEL_VERSION=${MODEL_RELEASE} \
    HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_HOME=/tmp/hf

RUN useradd --uid 1000 --create-home model
USER 1000
EXPOSE 8080

CMD ["uvicorn", "model_server.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8080", "--log-level", "warning"]
