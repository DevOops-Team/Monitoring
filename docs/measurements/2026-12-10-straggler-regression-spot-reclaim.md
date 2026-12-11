# 스트래글러 격리 → 검사 → 복귀 회귀 · 겹친 실제 스팟 회수 (2026-12-10 저녁, GPU-335 · GPU-219)

- 범위: 2026-12-10 17:10 ~ 17:56 KST, eks-b (eks-a는 세대 3이 올라간 곳)
- 목적: 12/09 GPU-401로 검사 Job(`gpu-check`) 이미지가 ECR pull-through 캐시 주소 · trainer 1.26.0으로 바뀐 뒤 격리 → 검사 → 복귀가 그대로 도는지 한 번 확인. 판정 숫자(180초 · 1.5 · C 300초)는 다시 재지 않는다
- 버전: 분류기 1.78.0 ×2 · 복구 컨트롤러 2.38.1 → **2.39.0(17:22:35, 시험 도중 배포)** · relocator · 디스패처는 그날 운영 값
- 작업: 투입기 실험 `taerim-22` = 작업 `426acef7`(4랭크 · fsdp · `smollm2-wikitext2:2`), 17:10:57 제출 → 17:11:19 eks-b 4노드 Running, 정상 구간(`phase="steady"`) 17:14:18쯤부터
- 주입: 기현 틀(`prepare_fault_pod.py gpu-clock`)로 랭크 2 노드에 `gpu-clock` Pod → `nvidia-smi -lgc 300,300`. 분류기 발행을 5초마다 보다가 발행되면 바로 `-rgc`. `data.injections`는 사용자가 넣음
- 근거: Mimir(`ALERTS` · `train_rank_compute_seconds` · `train_current_step`), 분류기 로그, 복구 기록(DynamoDB `devoops-prod-recovery`), eks-b 노드 상태. 스팟 구간 원본은 `lab/spot-2026-12-10/`(레포 밖)

## 1. 스트래글러 회귀 — 통과

| 시각 | 무엇 | T0 기준 |
|---|---|---|
| 17:21:42 | T0, 랭크 2 `ip-172-28-91-248` 클럭 300 MHz (step 387쯤) | 0 |
| 17:22:20 | 랭크 2 계산 시간 1.37 → 6.80초, 나머지 세 랭크 1.14초 (비율 약 6) | + 38초 |
| 17:22:30 | `FailoverStraggler` pending | + 48초 |
| 17:25:30 | firing | + 3분 48초 |
| 17:25:34 | 분류기 발행 `straggler` · `evacuate_preemptive`(event `8051521c…`, 노드 · 작업 맞음) | + 3분 52초 |
| 17:25:40 | 클럭 제한 해제 | |
| 17:26:05 | 세대 1 마지막 step 445 | |
| 17:26:12쯤 | 노드 cordon + `devoops/faulty` (8초 간격으로 봄) | |
| 17:26:27 ~ 56 | 검사 Job `gpu-check-43de1c8eaf`: 이미지 `…ecr…/ghcr/devoops-team/trainer:1.26.0`, **pass 32.56회/초**(기준 20) | |
| 17:27:18 | 격리 해제, 노드 주석 `devoops/faulty-returned-at` | |
| 17:30:20 | 세대 2 첫 진행(체크포인트에서 이어 step 405), Pod 4개 = 예비 `…88-173` + `…81-220` · `…80-52` · `…88-108` | + 8분 38초 |
| 17:30:34 | 컨트롤러 `RECOVERED`(`QUARANTINE_AND_RETRY`, 근거 step 402) | |

- **발행 → 재개 약 4분 46초**(12/03 4분 35초와 비슷), **격리 → 복귀 약 1분**, 감지 3분 52초는 그동안 말해 온 범위(약 3분 25초 ~ 6분 30초) 안
- 검사 이미지를 새 주소에서 받아 통과했다 = GPU-401 뒤 회귀 없음
- 컨트롤러가 17:22:35에 2.39.0으로 바뀌었지만(발행 3분 전) 이 복구에는 영향이 없었다

### 남은 것 — 돌아온 노드는 예비가 되지 않는다

복귀 뒤 상태: 예비 노드 `…88-173`(`spare` + `devoops/spare`)에 옮겨 온 랭크가 돌고, 돌아온 `…91-248`은 `training`으로 비어 있다.
relocator `node_return.py`는 `devoops/faulty` 제거 · uncordon · 주석만 하고 역할은 안 건드리며, 디스패처는 예비 taint 노드의 빈 GPU만 예비 자리로 센다(`dispatcher.py` `fill_node_capacity`).
→ 그 작업이 끝날 때까지 그 클러스터의 예비 빈자리는 0. 그 사이 같은 클러스터의 다음 moveToSpare가 일반 빈 노드로 가는지 「자리 없음」이 되는지는 확인 못 했다.
담당(relocator · 디스패처) 김성모에게 역할 맞바꾸기를 제안함(12/10 17:44 Slack DM, 답 대기).

## 2. 겹친 실제 스팟 회수 (17:46, eks-b GPU 노드 5대 전부) — 사실만, 분석은 다음

| 시각 | 무엇 |
|---|---|
| 17:46:45 ~ 17:47:00 | `FailoverSpotNotice` 5대(작업 노드 4 + 돌아온 빈 노드 `…91-248`) |
| 17:46:49 ~ 17:47:04 | 분류기 사건 4건, 전부 `infra` · `evacuate_preemptive` · `job_id` `426acef7`(노드마다 1건). `…91-248`은 `spot.no_jobs`로 버림 |
| 17:46:49 이후 | 컨트롤러: 첫 사건 `a32ddfd4…`(예비 노드 `…88-173`)이 복구를 잡음(`spot_node_will_be_removed` → `QUARANTINE_AND_RETRY`) |
| 17:47:09 ~ 17:47:31 | 나머지 3건 `e6689235…` · `a2ad6986…` · `52ae8f78…` = HOLD `other`(「another recovery holds job lock」) → Slack `RecoveryHold`(`reason="other"`) |
| 17:47:45 | `FailoverPodExit` 1회. 분류기는 모델에만 물음(`none` 1.00, 원인 줄 없음) · 사건 안 냄 |
| 17:48:00 ~ 17:49:00 | `FailoverGpuNodeLost` 5대. 분류기 `node_lost.no_jobs` |
| 17:48:15 | 세대 3이 eks-a로 재제출, 컨트롤러 단계 `RESUMING` |
| 17:52:19 | 시험 끝이라 투입기 `stop_all.sh`로 중단(`user_stop`) → 첫 사건 `IGNORED` |
| 17:52:34 | `job.failed`(`job-426acef7-g0002-end`) = HOLD **`ambiguous_job_failure`**(300초 동안 같은 작업 · 세대의 분류기 사건이 여러 건) → Slack `RecoveryHold` |

- 세대 3은 중단 때까지 진행 step이 없었다. 다만 재제출 뒤 4분, 예고 뒤 5분 30초에 우리가 끊었으므로 「재개 실패」 근거는 아니다. 그동안 컨트롤러가 재개 근거를 6번 못 읽음(`evidence_input_error` = `manager JobSet name and UID required for current training evidence`)
- `ambiguous_job_failure`가 운영에서 처음 났다. 한 작업의 노드 여러 대가 같이 회수되면 분류기가 노드마다 사건을 내는 것이 원인으로 보인다(확인 전)

볼 것(다음): ① 한 작업의 여러 노드 스팟 예고를 사건 1건으로 묶을지 · 컨트롤러가 묶을지(HOLD `other` 3건 + `ambiguous_job_failure` 1건 = Slack 4번) ② 세대 3의 `evidence_input_error`가 정상 대기인지 ③ 스팟 예고 → 세대 3 재제출 약 90초
