# 분류기 모델 데이터셋 · 라벨 대응표 (ADR-45, GPU-191)

분류기의 AI 판정 모델(ADR-45)을 학습 · 평가할 데이터를 어디서 얻고, 각 출처의 라벨을 우리 `category`로 어떻게 옮기는지 적는다.
모델 출력은 `app` · `infra` · `network` · `none`(장애 아님) 네 가지다. `hw` · `driver`는 Xid 룰이 판정하므로 모델 범위에서 뺐다(2026-12-02, 그 전에는 여섯 가지). `hw_warn` · `site` · `straggler`도 룰 전용이라 모델에 없다.

- 확인한 날: 2026-11-26(외부 데이터) · 2026-11-30(우리 주입, 3 · 4절) · 2026-12-03(공개 글, 2.5절). 줄 수 · 라벨 값은 **파일을 받아 센 값**이다. 못 센 칸은 「미확인」으로 적었다.
- 대응이 분명하지 않은 것은 「미정」으로 두고 이유를 적었다.

## 1. 샘플 형식

```json
{"source": "kernel|pod|nccl", "text": "...", "context": ["..."], "label": "app|infra|network|none", "origin": "ours|gf-bench|denpex|synthetic|github|forum|so", "run_id": "..."}
```

- `text` · `context`의 줄은 모두 `classifier/classifier/normalize.py`의 `normalize()`를 거친다(`docs/classifier.md` 5절). 외부 데이터도 같은 함수를 쓴다.
- 학습 · 평가는 줄이 아니라 `run_id` 단위로 나눈다. 최종 평가는 `origin: ours`(우리 환경의 실제 줄)로 한다. 공개 글(2.5절)은 글 단위로 떼어 둔 평가 파일이 따로 있고, 우리 주입이 모자란 동안의 보조 평가로 쓴다.

## 2. 외부 데이터셋

| 데이터셋 | 실제로 든 것 (센 값) | 원문 줄 | 쓰임 | 라이선스 |
|---|---|---|---|---|
| [GF-Bench](https://github.com/cuiboyuan/nccl_log_rca_bench) | **예시 실행 8개뿐**(정상 4 · OOM 2 · 스트래글러 2), 파일 40개 · 3,212줄. NCCL 줄 2,092개는 전부 `INFO` · `CALL` 수준 | 있음 | 보조 학습 (`app` · `none`) | 저장소에 없음 → 저자 확인 전에는 재배포 안 함 |
| [Denpex fixtures](https://github.com/denpexzero/denpex-gpu-failure-fixtures) | 공개 이슈 25건, 라벨 18종, 오류 문구 354줄(건당 1 ~ 46줄) | 있음 | 보조 학습 (`app`) | MIT |
| [Delta A100 · H100](https://doi.org/10.5281/zenodo.15287639) | 정규식 매칭 뒤 집계 피클 5개 + Xid 정규식 표 143행. **원문 로그 줄 없음**(원본 300GB+는 비공개) | 없음 | 학습 안 씀. Xid 분류 참고 · 합성 줄 형식 참고 | CC-BY-4.0 |
| [ClusterWise](https://huggingface.co/datasets/MachaParfait/ClusterWise) | parquet 145개 · 221GB. 온도 · 전력 · 작업 기록 + 숫자 `xid` 열. **로그 문구 없음** | 없음 | 안 씀 (받지 않음, README · 파일 목록만 확인) | CC-BY-4.0 |
| [ORNL Summit DBE](https://doi.ccs.ornl.gov/dataset/56c244d2-d273-5222-8f4b-f2324282fab8) | V100 메모리 2비트 오류(Xid 48) 때의 GPU 상태: Xid 기록 · 1Hz 측정값 · 재부팅 로그 · 작업 기록 (설명 페이지 기준, Globus로만 받을 수 있어 받지 않음) | 미확인 | 안 씀. 있어도 `hw` 한 종류(Xid 48)이고 Xid는 룰 몫 | 미확인 |
| [Loghub](https://github.com/logpai/loghub) | 시스템 16종(Android · Apache · BGL · HDFS · HPC · Hadoop · Linux · OpenSSH · OpenStack · Spark · Thunderbird · Zookeeper 등)의 일반 로그. **GPU 로그 없음** | 있음 | 안 씀 (사전 학습 비교에만 쓸 수 있음) | 저장소 표기 불명확 |

ADR-45 v2와 다른 점 (파일을 받아 보고 알게 된 것):

- **GF-Bench 저장소에는 220회 전체가 없다.** 예시 8회만 들어 있고, 전체는 GPU 2장으로 스크립트를 돌려 다시 만들어야 한다.
- **Delta는 라이선스가 있다(CC-BY-4.0).** 대신 원문 줄이 없어 줄 분류 학습에는 못 쓴다.
- **ClusterWise도 원문 줄이 없다.** `hw` 보강에 쓸 문구가 없다.

Delta 피클은 열지 않았다(피클은 여는 순간 코드가 실행될 수 있다). `pickletools`로 안에 든 문자열만 훑어 원문 줄이 없음을 확인했다.

### 2.1 GF-Bench 라벨 → category

라벨은 실행 단위(`dataset/labels/*.csv`의 `fault_type`)다. 줄 단위로 다시 붙여야 한다.

| `fault_type` | 실행 수 | category | 붙이는 줄 |
|---|---|---|---|
| `no_fault` | 4 | `none` | 전체 줄 |
| `cuda_oom` | 2 | `app` | `stdout.log` · `stderr.log`의 `CUDA out of memory` 줄과 그 traceback. 나머지 줄은 `none` |
| `gpu_straggler` | 2 | 안 씀 | 스트래글러는 룰 전용(ADR-37). 남는 줄도 주입기가 직접 찍은 `injecting delay of N seconds`뿐이라 배울 것이 없다 |

- NCCL 줄은 `호스트:PID:TID [랭크] NCCL INFO …` 형식이다. 우리 trainer 로그에는 이 형식이 없다(NCCL 디버그를 켜지 않음) → 지금 `normalize()`는 이 머리말을 지우지 않는다. **쓰기로 하면 패턴 추가 필요.**
- 환경이 다르다: A40 2장 · 컨테이너 1개 · PyTorch 2.4.1 · NCCL 2.20.5 (우리는 T4 · Pod마다 랭크 1개 · NCCL 2.21.5).

### 2.2 Denpex `failure_type` → category

| `failure_type` (건수) | category | 이유 |
|---|---|---|
| `OOM_FRAGMENTATION`(3) · `PINNED_HOST_MEMORY_ALLOCATION_LIMIT`(1) | `app` | 메모리 부족 |
| `GRADIENT_EXPLOSION`(2) · `NAN_LOSS`(1) | `app` | 학습 발산 |
| `STATE_DICT_SHAPE_MISMATCH`(1) · `TENSOR_DEVICE_MISMATCH`(1) · `VERSION_MISMATCH`(3) · `DEEPSPEED_ZERO3_PARTITIONED_CHECKPOINT_SHAPE_MISMATCH`(1) | `app` | 코드 · 설정 오류 |
| `FSDP_ERROR`(1) · `DDP_ERROR`(1) · `DEEPSPEED_ERROR`(2) · `TORCH_COMPILE_DYNAMO`(1) · `TORCH_COMPILE_AOTI`(1) · `TORCH_COMPILE_INDUCTOR`(1) | `app` | 프레임워크 안의 예외 |
| `SILENT_HANG`(2) | 미정 | 오류 줄 없이 멈춘 경우. 줄 분류 대상이 아닐 수 있다 |
| `CHECKPOINT_CORRUPTION`(1) · `DEEPSPEED_NVME_CHECKPOINT_RACE`(1) | 미정 | 저장소 문제(`infra`)인지 코드 문제(`app`)인지 문구를 읽고 정해야 한다 |
| `DEVICE_ASSERT`(1) | 미정 | 잘못된 메모리 접근. `app`이 유력하나 Xid를 동반하면 룰 몫 |

25건 중 21건이 `app`, 4종 5건이 미정이다. `infra` · `network` · `hw` · `driver`는 없다.

### 2.3 Delta Xid 분류 (참고만)

`regex_with_new_gpu.tsv`가 Xid 번호마다 `Category`를 붙인다. 우리 Xid 판정은 `rules.yaml`(NVIDIA Xid Catalog 기준)이 정하므로 **라벨로 쓰지 않고**, 표에 없는 Xid 번호를 모델로 넘길 때 참고한다.

| Delta `Category` (행 수) | 우리 category |
|---|---|
| `GPU_HARDWARE`(9) · `GPU_MEM`(1) · `GPU_PCIE`(9) | `hw` |
| `GPU_DRIVERS`(12) | `driver` |
| `GPU_USER_APP`(3) | `app` |
| `GPU_HARDWARE_DRIVERS`(40) · `GPU_USER_DRIVERS`(27) · `GPU_MULTI`(7) | 미정 (원인 후보가 둘 이상) |
| `GPU_RESERVED`(20) · `GPU_UNUSED`(15) | 안 씀 |

### 2.4 찾아봤지만 안 쓰는 것 (2026-11-26 검색)

Hugging Face(검색어 25개: `nccl` · `xid` · `gpu failure` · `cuda error` · `cuda out of memory` · `log anomaly` · `syslog` · `incident log` 등, 169건)와 Kaggle(검색어 5개)에서 이름이 가까운 것을 열어 봤다. 전수 확인은 아니다.

| 데이터셋 | 실제 내용 | 안 쓰는 이유 |
|---|---|---|
| HF `emgena/nccl_multi_gpu_allreduce_timeout_watchdog_teaser` | 500행. LLM이 만든 장애 대응 대화, 유료 상품의 맛보기판 | 실제 로그가 아님. CC-BY-NC |
| HF `akankshakshurai/cuda-error-resolution-analysis` | PyTorch 포럼 글 덤프 1.5GB | 원인 라벨 없음. 오류 문구는 진짜지만 대부분 `app` |
| HF `Swapnil007-Curious/kanvas-gpu-failure` | 작업 18,890건의 스케줄링 · 측정 수치와 실패 여부 | 로그 문구 없음 |
| HF `project-vajra/nccl-*` | NCCL all-reduce 성능 측정 CSV | 장애 로그 아님 |
| HF `bolu61/loghub_2` | Loghub 2.0 사본 5GB | GPU 로그 아님 |
| HF `lumicero/xids-dataset` | 침입 탐지 데이터 | 이름만 비슷함 (Xid 아님) |
| HF `denpex/denpex-gpu-failure-fixtures` | GitHub와 같은 25건 | 2.2절에 이미 반영 |
| Kaggle `ramprasadatluri/gpu-cluster-straggler-nccl-sync-telemetry` | 스크립트(`generate_data.py`)로 만든 합성 수치 85,000행 | 합성 · 로그 문구 없음 |
| Kaggle `beatsprom/autonomous-cloud-gpu-and-distributed-serving-2026` | LLM 학습용 합성 대화 2,500행 | 실제 로그가 아님 |
| Kaggle `stanislavkublitskiy/t4-gpu-telemetry-baseline-kaggle` | T4 2장의 `nvidia-smi` 측정값, 정상 동작만 | 장애 없음 · 로그 문구 없음 |

**없는 이유**: 운영 로그는 개인정보 · 규정 때문에 공개되지 않고(Delta가 원본 300GB를 뺀 이유), 원인 라벨은 누군가 일부러 장애를 주입해야 생긴다(GF-Bench가 그렇게 했지만 OOM · 스트래글러 두 종류뿐). `network` · `infra` 줄은 우리가 직접 주입해 만든다.

### 2.5 공개 글에 붙은 실제 로그 (2026-12-03)

완성된 데이터셋은 없지만, 사람들이 GitHub 이슈 · PyTorch 포럼 · Stack Overflow에 붙여 둔 장애 로그는 있다. 글 1,508건을 받아 원인 줄만 골라 라벨을 붙였다.
파일 · 출처 · 라이선스 · 라벨 기준 · 만드는 순서는 `datasets/classifier-model/README.md`에 있다.

| | 학습 (`ext-train.jsonl`) | 평가 (`ext-eval.jsonl`) |
|---|---|---|
| 줄 (글) | 489 (366) | 196 (156) |
| `network` | 35 | 9 |
| `infra` | 344 | 141 |
| `app` | 110 | 46 |

- **라벨 기준이 두 가지다.** ML 쪽 글(PyTorch · NCCL) 674건은 글을 읽고 **글의 원인**으로 붙였다(원인이 확인되지 않은 257건은 버림). AWS 쪽 글 461건은 **줄**로 붙였다 — 글의 실제 원인은 대부분 글쓴이의 설정 실수지만, 우리 학습 Pod에서는 저장소 · 인증을 플랫폼이 넣어 주므로 같은 줄이 찍히면 `infra`다.
- **`network`가 적다.** 통신이 원인으로 확인되는 글이 드물다(674건 중 57건, 원인 줄까지 있는 글은 24건). 평가의 `network`는 글 5개뿐이다.
- **증상 줄은 원인을 가르지 못한다는 것을 글 수로 확인했다.** Watchdog timeout이 찍힌 글의 원인은 `app` 30 · `network` 2 · `infra` 1, `unhandled system error`는 `app` 23 · `network` 20 · `infra` 4, `Connection closed by remote peer`는 `app` 9 · `network` 6이다. 3절의 「끊기는 한 줄로 못 가른다」와 같은 결론이고, **Watchdog timeout도 공개 글에서는 대부분 `app`이다**(우리 ⑩ 버리기에서는 이 줄이 `network`의 고유한 줄이었다).
- **결정(2026-12-03): Watchdog timeout 줄은 증상 줄로 본다.** 이 줄 하나로는 `network`라고 판정하지 않고 「모르겠다」(hold)로 넘긴다. 학습 · 평가의 원인 줄에서도 뺀다(「상대가 끊었다」류와 같은 처리). 그래서 11/30 주입 평가의 `network` 14줄(전부 이 계열)은 평가에서 빠지고, `network` 평가는 새 주입(부분 손실 · 지연)에서 다른 줄이 남는지에 달렸다.
- 2026-12-03에 고정했다. 이 뒤의 EKS 주입 결과를 보고 나누기 · 라벨을 고치지 않는다.

## 3. 우리 장애 주입 → 라벨

주입 종류가 곧 라벨이다. 주입 시각 ~ 복구 구간의 줄에 붙인다. 절차는 `deploy/README.md` 「장애 주입」.
⑩ ~ ⑫ · ④는 2026-11-30에 각 1회 실행했다. 줄 원문과 비교표는 `docs/measurements/2026-11-30-fault-injection.md` 3 · 4절.

| 주입 | category | 남는 줄 | 상태 |
|---|---|---|---|
| ① trainer 강제 종료 | `app` | 죽은 Pod: `failed (exitcode: -9)` · `Signal 9 (SIGKILL) received` / 살아 있던 랭크: `ncclRemoteError … Connection closed by remote peer` | 실행함 (11/23 · 11/25 · 11/30) |
| ② · ③ `dcgmi` Xid 주입 | 라벨할 줄 없음 | `dcgmi` 주입은 커널 로그를 남기지 않는다 | 실행함 |
| ④ GPU 노드 종료 | 안 씀 (`infra`, 룰 `node_lost`가 맞게 냄) | 죽는 노드의 랭크: `Received 15 death signal, shutting down workers` 2줄(인스턴스 종료가 SIGTERM으로 온다) / 살아 있던 랭크: `ncclRemoteError … Connection closed by remote peer` | 실행함 (11/30) |
| ⑤ 클러스터 전체 | 안 씀 (`site`는 룰 전용) | — | 미실행 |
| ⑥ OOM 두 가지 | `app` | `CUDA out of memory` · 컨테이너 `OOMKilled` | 미실행 |
| ⑦ 스트래글러 | 안 씀 (룰 전용) | — | 미실행 |
| (계획) NaN · 예외 | `app` | traceback | 장애 주입 CLI에 없음 |
| ⑩ 통신 차단 — 버리기 | `network` | 10분 뒤 `Watchdog caught collective operation timeout … Timeout(ms)=600000` → `exitcode: -6`. **이 주입에만 나오는 줄** | 실행함 (11/30) |
| ⑩ 통신 차단 — 끊기 | `network` (줄 하나로는 ①과 못 가름) | 2초 뒤 `ncclRemoteError … Connection closed by remote peer` → `exitcode: -6`. 앞 줄은 ① · ⑫에서도 나온다 | 실행함 (11/30) |
| ⑩-2 통신 부분 손실 30% | `network` (줄은 ⑩ 버리기와 같다) | step이 바로 멈추고 10분 뒤 `Watchdog caught collective operation timeout` → `exitcode: -6`. **새 줄 없음** | 실행함 (12/03) |
| ⑩-2 통신 지연 100ms + 손실 10% | 라벨할 줄 없음 | **줄이 없다.** 안 죽고 한 step에 11분. 알람도 안 울린다 | 실행함 (12/03) |
| ⑪ S3 권한 회수 | `infra` | 학습 중 `ckpt-sidecar`: `sidecar.error … (AccessDenied) when calling the PutObject operation`(trainer는 안 죽음) / 재시작 뒤 `ckpt-init`: `init.download_failed … (403) when calling the HeadObject operation: Forbidden` | 실행함 (11/30) |
| ⑫ 디스크 채우기 (`/ckpt`) | 안 씀 (`infra`, 룰 몫) | **원인 줄 없음**. `No space left`는 안 찍히고 Pod `Evicted` · trainer `ContainerStatusUnknown`. 남는 줄은 `Process 1 got signal: 15`뿐 | 실행함 (11/30) |
| (계획) `/dev/kmsg`에 `NVRM: Xid` 줄 | `hw` (`origin: synthetic`) | 합성 Xid 줄 | 장애 주입 CLI에 없음 |

**모델에 넣는 조건**: trainer가 죽고, ①과 다른 줄이 남는 주입만 그 클래스의 학습 데이터로 쓴다. 종료 사유나 멈춤으로만 드러나는 것은 룰 · 기존 알람이 맡는다(ADR-45 v5의 갈림길).

**11/30 실측으로 갈린 것**

| 원인 | 판정 | 근거 |
|---|---|---|
| 통신 무응답(버리기) | ~~모델로 가른다~~ → **줄 하나로는 안 가른다(12/03)** | 11/30에는 이 주입에만 나오는 줄(Watchdog timeout)이었지만, 공개 글에서 이 줄이 나온 글의 원인은 `app` 30 · `network` 2였다(2.5절). 사용자 코드가 멈춰도 같은 줄이 찍힌다 |
| 통신 끊김(끊기) | 지금 형식(한 줄)으로는 못 가른다 | `Connection closed by remote peer`는 「상대 랭크가 사라졌다」는 결과라 ① · ⑫에서도 나온다. 차이는 줄이 아니라 누가 어떻게 죽었나다: ① = 죽은 랭크에 `-9`, NCCL 오류는 다른 랭크 / 끊기 = NCCL 오류를 찍은 그 랭크가 `-6` |
| S3 권한 | 모델로 가를 수 있다 | 고유한 줄이 있다. 다만 `trainer`가 아니라 `ckpt-sidecar` · `ckpt-init` 컨테이너다 |
| 디스크 | 룰 | 줄이 없다. `kube_pod_status_reason{reason="Evicted"}`로 본다 |

**검토 중 — 샘플 형식 넓히기**(1절, 결정 전): 끊기와 강제 종료를 가르려면 줄에 더해 **랭크별 종료 코드 · 종료 사유 · 먼저 죽은 랭크**가 입력에 있어야 하고, S3 권한을 쓰려면 읽는 컨테이너를 `ckpt-sidecar` · `ckpt-init`까지 넓혀야 한다(지금 분류기는 `trainer`만 읽는다). 모델을 붙이는 단계에서 정한다.

**①의 라벨 = `app`**(11/30 확정): ADR-45 주입 표는 「rank 하나 SIGKILL」을 `network` 주입으로 적었지만, 죽은 랭크에 `SIGKILL`이 찍히는 것으로 진짜 통신 장애(⑩)와 구별된다. 살아 있던 랭크의 NCCL 줄만 보면 구별되지 않는다는 점은 위 표와 같다.

**알아 둘 것**: `SIGABRT`로 죽는 경우(⑩ 둘 다)는 오류 줄이 찍힌 뒤 Pod가 끝나기까지 5분이 걸린다(노드의 코어 덤프 수집 제한). 줄을 모을 때 구간을 그만큼 길게 잡는다. `normalize()`는 `Signal 6 (SIGABRT) received by PID 61`의 PID를 지우지 않는다(고칠 것).

## 4. 지금 가진 양 (2026-11-30)

| category | 우리 주입 로그 | 외부 보조 |
|---|---|---|
| `app` | 주입 ① 6회(11/23 2회 · 11/25 3회 · 11/30 1회) + 주입이 아닌 코드 오류 1건(11/25 dtype 불일치) | GF-Bench OOM 2회 · Denpex 21건 · 공개 글 156줄(12/03, 2.5절) |
| `none` | 정상 실행 로그 (Loki 30일 보존) | GF-Bench 정상 4회 |
| `network` | 2회(11/30 버리기 1 · 끊기 1). 끊기는 지금 형식으로는 `app`과 같은 줄 | 공개 글 44줄(12/03) |
| `infra` | 1회(11/30 S3 권한, 사이드카 · 초기화 컨테이너 줄). 디스크 1회는 줄이 없어 못 씀 | 공개 글 485줄(12/03). 문구가 단조롭다(자격 증명 없음 · 엔드포인트 연결 실패 · `AccessDenied`가 대부분) |
| `hw` | 0 (실제 `NVRM: Xid` 줄이 한 건도 없음, GPU-218) | 0 (합성만 가능) |
| `driver` | 0 | 0 |

**`network` · `infra`가 0에서 벗어났지만 각 1 ~ 2회다.** 학습하려면 방법을 바꿔 가며 반복 주입해야 하고(ADR-45 4단계), `hw` · `driver`는 여전히 합성 줄뿐이다.

**12/03 저녁 — 통신 변형 2종 주입 결과**: 방식을 바꿔도(부분 손실 · 지연) `network`의 새 원인 줄은 나오지 않았다(3절 표, `docs/measurements/2026-12-03-network-degrade-node-load.md`). 우리 환경에서 통신 품질 저하는 응용 쪽에 「늦음」으로만 보인다 → 우리 주입으로 만든 `network` 평가 줄은 여전히 0줄이고, `network` 평가는 공개 글 9줄(글 5개)뿐이다. 12/02의 기준으로는 Jev 쪽이지만 자체 모델을 먼저 학습 · 채점해 본다(사용자 12/03).

**12/03**: 공개 글로 `infra` · `app`의 학습 줄은 생겼지만 `network`는 44줄뿐이고, 공개 글은 우리 환경(Pod마다 랭크 1개 · TCP 소켓 · 사이드카)의 줄이 아니다. 우리 환경에서 맞히는지는 여전히 주입으로만 확인된다. `hw` · `driver`는 모델 범위에서 빠졌다(첫머리).
