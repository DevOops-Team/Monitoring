# 분류기 AI 모델 데이터 — 공개 글에서 모은 오류 줄 (ADR-45, GPU-191)

분류기의 AI 판정 모델(ADR-45)을 학습 · 평가하는 데 쓰는 줄이다. 사람들이 공개 글에 붙여 둔 실제 장애 로그에서 원인 줄만 골라 라벨을 붙였다.
전체 데이터 구성과 다른 출처(우리 장애 주입 · 라이브러리 문구)는 `docs/classifier-dataset.md`에 있다.

**2026-12-03에 고정했다.** 이 뒤에 하는 EKS 장애 주입 결과를 보고 나누기 · 라벨을 고치지 않는다(평가 결과를 본 뒤 고치면 점수가 부풀려진다). 고치면 아래 체크섬과 날짜를 같이 바꾼다.

| 파일 | 줄 | 글 | network | infra | app | sha256 (앞 16자) |
|---|---|---|---|---|---|---|
| `ext-train.jsonl` | 489 | 366 | 35 | 344 | 110 | `9eae679db38b4402` |
| `ext-eval.jsonl` | 196 | 156 | 9 | 141 | 46 | `1095e1c8957793a0` |

- 학습 · 평가는 **글 단위**로 나눴다(글 ID 해시로 7:3). 한 글의 줄이 양쪽에 갈라져 들어가지 않는다.
- `none`(장애 아님) 줄은 여기 없다. 우리 실행 로그에서 따로 만든다.
- **network가 적다.** 통신이 원인으로 확인되는 글 자체가 드물다. 평가의 network는 글 5개뿐이라 이 파일만으로 낸 network 점수는 크게 흔들린다.

## 출처와 라이선스

| 출처 | 글 수 | 조건 |
|---|---|---|
| GitHub 이슈 — 공식 저장소 12곳(pytorch/pytorch · NVIDIA/nccl · huggingface/accelerate · huggingface/transformers · Lightning-AI/pytorch-lightning · ray-project/ray · boto/boto3 · boto/botocore · boto/s3transfer · aws/aws-cli · aws/aws-sdk-pandas · fsspec/s3fs) | 253 | 글쓴이 저작물. 오류 줄만 인용하고 출처를 줄마다 적는다 |
| PyTorch 포럼 (discuss.pytorch.org) | 34 | 위와 같음 |
| Stack Overflow | 235 | **CC BY-SA** (글 작성 시점에 따라 2.5 · 3.0 · 4.0, https://stackoverflow.com/help/licensing). `origin`이 `so`인 줄은 같은 조건으로 공유한다 |

줄마다 출처 글 주소(`url`)를 적었다. 글 본문 · 답글은 싣지 않았다. 글에 붙어 있던 로그 중 원인 줄만, 아래 처리를 거친 모양으로 실었다.
자기 글에서 나온 줄을 빼 달라는 요청은 이 레포의 이슈로 받는다.

## 줄에 한 처리

1. `classifier/classifier/normalize.py`의 `normalize()` — 시각 · 주소 · PID · 랭크 번호 등을 자리 표시로 바꾼다(분류기가 추론 때 쓰는 것과 같은 함수).
2. 글쓴이를 가리킬 수 있는 값 지우기 — NCCL 줄 머리의 호스트 이름 → `<HOST>`, 홈 경로 → `/home/<USER>`, 12자리 계정 번호 → `<ACCOUNT>`, 버킷 이름 → `s3://<BUCKET>`.

## 라벨

| 글 종류 | 기준 | 누가 |
|---|---|---|
| ML 쪽(PyTorch · NCCL 이슈, 포럼) 674건 | **글의 원인**. 같은 오류 줄이라도 글마다 원인이 달라 제목 · 본문 · 답글을 읽고 정했다. 원인이 확인되지 않으면 `unknown`으로 두고 싣지 않았다. 기준은 `tools/LABELING.md` | LLM(Claude Sonnet)이 초안, 스크립트 검사(줄 번호 · 근거 인용이 원문에 있는지) + 사람이 표본 검수 |
| AWS 쪽(Stack Overflow · boto · aws-cli) 461건 | **줄**. 「우리 학습 Pod에서 이 줄이 찍혔다면 무엇이 고장인가」. 자격 증명 · 권한 · 엔드포인트 연결 · 없는 버킷/객체 · 조절 · 서버 오류 = `infra`, 잘못 만든 요청 = `app`. 목록에 없는 오류 코드는 버렸다 | 규칙(`tools/label_aws.py`) |

ML 쪽 674건의 원인 분포: app 283 · unknown 257 · skip 59 · network 57 · infra 14 · hw 4. 이 가운데 원인 줄까지 뽑힌 글만 샘플이 됐다.

증상만 말하는 줄(`ChildFailedError` · `exitcode` · `Connection closed by remote peer` · `unhandled system error` · Watchdog timeout)은 원인 줄로 쓰지 않았다. 이런 줄이 나온 글의 원인을 세어 보면 한쪽으로 정해지지 않는다(글 수):

| 증상 줄 | app | network | infra |
|---|---|---|---|
| `ChildFailedError` | 72 | 7 | 0 |
| Watchdog timeout | 30 | 2 | 1 |
| `unhandled system error` | 23 | 20 | 4 |
| `Connection closed by remote peer` | 9 | 6 | 0 |

## 필드

```json
{"source": "pod", "text": "<HOST>:1756:1871 [1] include/socket.h:390 NCCL WARN Connect to <IP><PORT> failed : No route to host", "context": [], "label": "network", "origin": "github", "run_id": "gh:pytorch/pytorch#39388", "url": "https://github.com/pytorch/pytorch/issues/39388", "confidence": "likely", "ib": false, "held_out": false, "ambiguous": false}
```

| 필드 | 뜻 |
|---|---|
| `text` · `label` · `source` · `context` · `origin` · `run_id` | `docs/classifier-dataset.md` 1절의 샘플 형식. `origin` = `github` · `forum` · `so`, `run_id` = 글 ID |
| `url` | 출처 글 |
| `confidence` | `confirmed`(글쓴이가 해결을 확인했거나 관리자가 단정) · `likely`(추정이 그럴듯하거나 줄이 원인을 직접 말함) · `rule`(AWS 쪽 규칙) |
| `rule` · `local_s3` | AWS 쪽 줄만: 걸린 규칙, 로컬 S3 흉내(localstack · minio) 글인지 |
| `ib` | InfiniBand · RoCE 줄(우리는 TCP 소켓이라 환경이 다르다) |
| `held_out` | 2026-11-30 우리 주입 평가에 나오는 문구(`AccessDenied` · 403 등). 학습에 넣으면 그 평가는 「본 적 있는 문구」 시험이 된다 |
| `ambiguous` | 「상대가 끊었다」류 문구 |
| `seen_in_train` | 평가 파일만: 글자까지 같은 줄이 학습 파일에도 있다(52줄). 「처음 보는 줄」 점수를 따로 낼 때 쓴다 |

`ib` · `held_out` · `ambiguous` · `seen_in_train`은 표시만 한 것이다. 넣을지 뺄지는 학습 · 평가 스크립트가 정한다.

## 다시 만들기

`tools/`의 스크립트를 아래 순서로 돌린다. 받은 글 원문(`tools/raw/`) · 중간 결과(`tools/work/`)는 레포에 없다.

| 순서 | 스크립트 | 하는 일 |
|---|---|---|
| 1 | `collect.py` · `collect_comments.py` | 글 · 댓글 받기 (GitHub은 `gh` 로그인 필요) |
| 2 | `prep_posts.py` | 글 하나 = 한 줄로 모으고 오류 후보 줄 뽑기 |
| 3 | `label_aws.py` | AWS 쪽 줄 라벨 |
| 4 | `make_batches.py` → `LABELING.md` 기준으로 라벨 → `work/labels/*.jsonl` | ML 쪽 글 라벨 |
| 5 | `build_external.py` | 검사 · 합치기 · 글 단위 7:3 → `ext-train.jsonl` · `ext-eval.jsonl` |

글은 그 사이에 고쳐지거나 지워질 수 있고 라벨도 다시 붙이면 달라질 수 있다. 같은 파일이 다시 나오는 것은 5번만이다(2026-12-03에 받은 원문 · 라벨로 확인).
