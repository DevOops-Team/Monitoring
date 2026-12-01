# 장애 주입 — 메모리 부족 2가지 · 스트래글러 · 같은 Xid 연속 (GPU-222 · GPU-296 · GPU-221)

- 측정: 2026-12-01 14:44 ~ 16:10 KST, EKS `eks-a`(CPU 1대 + GPU 5대, `g4dn.xlarge`)
- 구성: Monitoring v1.59.1 · 분류기 1.59.0 ×2, 복구 컨트롤러 실행 모드(2.18.1 → 14:49 2.18.2, `straggler_auto_migration_enabled: false`), 주입 전 소비 지연 0
- 방법: Mimir 지표 · 알람 이력(`ALERTS`, 5초 간격 조회), 분류기 로그(`kubectl logs`, `event.published`), Loki(trainer · 커널 로그), 제출 화면의 실행 기록
- 작업은 주입마다 새로 냈다(작업당 복구 3회 한도). 주입 시각은 `data.injections`에 넣었다
- 사건 본문(`raw.log_line` · `straggler_evidence`)은 보지 못했다 — 분류기 로그에 안 찍힌다

## 1. 시각표

| 주입 | 작업 · 노드 | T0 | 원인 알람 발화 | 발행 | T0 → 발행 | 판정 | 컨트롤러 |
|---|---|---|---|---|---|---|---|
| ⑥ GPU 메모리 부족 | `9974bfae` 두 랭크 | 14:46:19 (죽은 시각) | `FailoverPodExit` 14:46:39 (`Error`) | 14:46:50.98 | 31초 | `app` · `refuse` ×2 | 거절(`classifier_refuse`), 새 세대 없음 |
| ⑥ 컨테이너 메모리 부족 1회 | `e1b6ca20` 두 랭크 | 14:47:24 (죽은 시각) | `FailoverPodExit` 14:47:39 (`OOMKilled`) | 14:47:55.02 | 31초 | `app` · `refuse` ×2 | 거절, 새 세대 없음 |
| ⑥ 컨테이너 메모리 부족 2회 | `d2081061` 두 랭크 | 15:45:47 (죽은 시각) | `FailoverJobFailed` 15:46:05 | 15:46:24.79 | 38초 | **`app` · `restart_in_place`, `node` 없음** | **15:47:00 재시작 1회**(작업은 사람이 취소) |
| ⑦ 스트래글러 | `10cab0bc` 랭크 2 · `…85-113` | 15:18:24 | `FailoverStraggler` 15:29:06 (pending 15:19:06) | 15:29:19.87 | 10분 56초 | `straggler` · `evacuate_preemptive` | HOLD(`straggler_auto_migration_disabled`) 15:29:27 |
| ③ Xid 13 1차 | `bb679865` 세대 1 · `…85-113` | 15:58:11 | `FailoverXidDcgm` 15:58:37 | 15:58:49.83 | 38.7초 | `app` · `restart_in_place` | 재시작 → 세대 2 첫 step 16:01:00 |
| ③ Xid 13 2차 | `bb679865` 세대 2 · 같은 노드 | 16:03:29 | `FailoverXidDcgm` 16:03:52 | 16:04:04.83 | 35.6초 | `app` · `restart_in_place` | 재시작 → 세대 3 첫 step 16:06:05 |

- ⑥의 T0은 제출 시각이 아니라 프로세스가 죽은 시각이다(trainer · 커널 로그). 제출은 `9974bfae` 14:44:00 · `e1b6ca20` 14:45:04 · `d2081061` 15:45:14
- 세대의 첫 step 시각은 5초 간격 조회의 첫 샘플(수집 15초)이라 최대 15초 늦게 적혀 있다

## 2. ⑥ 메모리 부족

### GPU 메모리 부족 — 통과

- 방법: 기본 코드에 `batch_size_per_gpu` 64. 학습 시작 10초 뒤 두 랭크가 같은 초에 죽었다
- 원문: `torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 384.00 MiB. GPU 0 has a total capacity of 14.74 GiB of which 290.19 MiB is free. …` → 분류기가 찾는 글자(`CUDA out of memory`)와 맞는다. 종료 사유는 `Error`(exitcode 1)
- `refuse` → 컨트롤러 거절 → `RecoveryRejected` → Slack `[REJECTED]` 1건

### 컨테이너 메모리 부족 — 두 번 중 한 번 빗나갔다

- 방법: 호스트 메모리 15GiB를 잡는 시험용 `train.py`(trainer 한도 14Gi). 13GiB를 찍은 직후 커널이 죽였다
- trainer 로그에는 메모리 부족 줄이 없다. 커널 로그에는 온다: `Memory cgroup out of memory: Killed process … (python3.11) … anon-rss:14433776kB`(Loki `service_name="kernel"`, 두 번 모두)
- `g4dn.xlarge`(16GiB)에서도 `Evicted`가 아니라 `OOMKilled`로 떨어졌다
- **1회(14:47)**: `FailoverPodExit`가 죽은 Pod를 봤고 사유 `OOMKilled` → `refuse`. 기대대로
- **2회(15:45)**: 죽은 Pod가 `FailoverPodExit`가 보기 전에 지워졌다 → `FailoverJobFailed`만 발화 → 종료 사유를 모르고 trainer 로그에도 줄이 없어 `restart_in_place` · `node` 없음 → 컨트롤러가 재시작을 시작했다. 같은 자리에서 또 죽을 작업이라 사람이 취소했다
- 런북 ⑥에 적어 둔 우려(죽은 Pod가 먼저 지워지면 컨테이너 메모리 부족은 `refuse`가 안 나간다)가 실제로 일어났다. 어느 경로로 잡히는지는 Pod가 지워지는 시각에 달렸다
- **고침(같은 날, GPU-222)**: 작업 실패를 판정할 때 그 작업 Pod의 UID가 든 커널 로그 `oom-kill:constraint=CONSTRAINT_MEMCG` 줄을 찾아 `refuse`로 낸다. 위 조회를 그때 시각으로 다시 돌린 결과: `d2081061` 세대 1(15:46:05) · 세대 2(15:48:00) · `e1b6ca20` = 줄 찾음, GPU 메모리 부족이었던 `9974bfae` = 없음. 재주입 결과는 8절

### 같이 본 것

- 두 랭크가 같은 초에 죽으면 `pod_exit` 사건이 랭크마다 1건(작업당 2건), 컨트롤러 거절 카운터도 작업당 2. Slack은 작업당 1건으로 묶여 왔다(11/30에 본 것과 같다)
- 거절 → Slack까지 약 1분(`e1b6ca20`: 발행 14:47:55 → Slack 14:49)

## 3. ⑦ 스트래글러 — 통과

- 방법: 랭크 2 노드의 GPU 클럭을 `nvidia-smi -lgc 300,300`으로 제한(1155 → 300 MHz), 11분 38초 뒤 `-rgc`로 해제(15:30:02)

| | 주입 전 | 주입 중 | 해제 뒤 |
|---|---|---|---|
| 랭크 2 계산 시간(`train_rank_compute_seconds`) | 1.37초 | 6.82초 | 1.37초 |
| 랭크 0 · 1 계산 시간 | 1.38초 | 1.14초 | 1.37초 |
| 랭크 0 · 1 통신 대기(`train_rank_comm_seconds`) | 약 1.0초 | 6.79초 | — |
| 비율(랭크 2 ÷ 중앙값) | 1.0 | 5.9 | 0.99 |
| step 하나(진행한 step 수 ÷ 시간) | 약 1.7초 | 약 6.9초 | 약 1.4초 |

- 비율은 주입 33초 안에 5.94가 됐다. 알람은 pending 10분을 채우고 발화, 발화 → 발행 14초
- 사건은 1건(알람은 2분 18초 떠 있었다). 판정이 `hold`가 아니라 **`evacuate_preemptive`** 였다 — 6배 느려지면 남은 step이 수백 개만 돼도 손해가 30분을 넘는다. 「학습이 짧아 옮겨라가 거의 안 나온다」는 전제는 이 정도 느려짐에서는 맞지 않았다
- 컨트롤러는 설정이 꺼져 있어 HOLD → `RecoveryHold` → Slack `[HOLD]`. 학습은 같은 노드에서 그대로 돌았다(재시도 0)
- 해제 뒤: 비율이 9초 만에 1.94, 약 50초 동안 1.7에 머물다 60초에 1.0. 알람은 82초 뒤 꺼졌다

### 주입 경로

- dcgm-exporter Pod의 `nv-hostengine` 컨테이너: 조회는 되지만 제한은 `The current user does not have permission to change clocks`로 거부(capabilities를 전부 뺀 컨테이너)
- SSM: EKS 노드가 하나도 등록돼 있지 않다(`InvalidInstanceId`)
- **된 방법**: 같은 이미지에 `SYS_ADMIN`만 더한 시험 Pod(`deploy/eks/fault-injection/gpu-clock-pod.yaml`). privileged · hostPID는 필요 없었다

## 4. ③ 같은 Xid 연속 — 통과

- 방법: 학습 중인 노드의 dcgm 엔진에 `dcgmi test --inject --gpuid 0 -f 230 -v 13`을 5분 18초 간격으로 두 번
- 2차 뒤 `DCGM_EXP_XID_ERRORS_COUNT{xid="13"}`가 1 → 2(`window_size_in_ms="600000"`), `FailoverXidDcgm`이 다시 발화, `gpu.fault` 2건. 두 사건의 `dedup_key` 시각 차이 315초
- 두 번 모두 같은 두 노드에서 재시작해 마지막 체크포인트부터 이어 갔다

| | 1차 | 2차 |
|---|---|---|
| 옛 세대 마지막 step | 153 | 241 |
| 새 세대 첫 step | 102 (체크포인트 100) | 202 (체크포인트 200) |
| 잃은 step | 53 | 41 |
| 발행 → 새 세대 첫 step | 약 2분 10초 | 약 2분 |

- 복구로 지워진 세대 2 Pod의 종료 알람(`FailoverPodExit` 2건)은 의도된 종료로 버려졌다(`classifier_alerts_total{outcome="intended"}` +2). HOLD · 거절 0, 소비 지연 0
- 정리: 그 노드의 dcgm-exporter Pod를 지워 주입값을 비웠다(새 Pod는 횟수 0)

## 5. 예상과 달랐던 것

1. **컨테이너 메모리 부족이 `restart_in_place`로 나갈 수 있다**(2절). 커널 로그의 `Memory cgroup out of memory` 줄은 매번 오므로 `job_failed` 판정 때 그 줄을 찾는 방법이 있다(미결)
2. **스트래글러 판정이 `evacuate_preemptive`**(3절). 지금 숫자(지속 600초 · 이전 비용 900초 · 안전 계수 2)로도 크게 느려지면 이전 권고가 나온다
3. **클럭 제한은 `nv-hostengine` 컨테이너에서 안 된다**(3절) → 시험 Pod를 새로 만들었다

## 6. 남은 것

- 컨테이너 메모리 부족이 `job_failed` 경로로 올 때의 판정(위 5-1)
- 스트래글러 자동 이전: 컨트롤러 2.19.0(16:13 배포, K8s #119)부터 실행 모드에서 켜진다 → 같은 주입으로 실제 이전 · 재개 1회 확인(한송이와 공동 시험), 그 뒤 판정 숫자 재검토
- 사건 본문 확인: `raw.log_line`(메모리 부족 줄) · `straggler_evidence`(지속 · 예상 이득)
- 안 한 주입: 방식이 다른 네트워크 주입(`tc netem`) · ⑤ CPU 노드만 끄기 · R6

## 7. ⑦ 스트래글러 자동 이전 — 통과 (16:59 ~ 17:14, 추가 시험)

- 구성이 3절과 다르다: 복구 컨트롤러 2.19.0(스트래글러 자동 이전 스위치 삭제, K8s #119) · 디스패처 · relocator 2.20.0(16:59 ~ 17:00 배포, 디스패처 span 추가). 분류기는 1.59.0 그대로
- 작업 `dab2eb21`(랭크 3개, 전체 3,105 step, 체크포인트 100 step마다, 16:53 제출). 랭크 2 노드 `ip-172-28-92-168`의 GPU 클럭을 `nvidia-smi -lgc 300,300`으로 제한(1050 → 300 MHz)
- 주입 전 확인: eks-a GPU 5장 중 3장 사용 · 예비 `…89-138` 빔 · cordon 없음 · 컨트롤러 소비 지연 0

| 시각 | 무엇 | T0부터 |
|---|---|---|
| 16:59:03 | 클럭 제한 (T0) | — |
| 16:59:55 | 랭크 2 비율 약 6(10초 간격 관찰의 첫 값. 16:59:40에는 1.0) | 52초 안 |
| 17:00:04 | 알람 대기(pending) 시작 = 사건 `ts` | 61초 |
| 17:10:04.82 | `FailoverStraggler` 발화를 분류기가 받음 | 11분 2초 |
| 17:10:04.86 | `gpu.fault` 발행, `straggler` · `evacuate_preemptive` 1건 | 11분 2초 |
| 17:10:15 | 컨트롤러 결정 끝(`decide` span 6.0초). HOLD가 아니다 | |
| 17:10:28 | relocator 접수 | |
| 17:10:35 | 세대 1의 마지막 step 295 | |
| 17:10:37 | 느린 노드 cordon + taint `devoops/faulty`, 세대 1 Pod 없음(10초 간격 관찰) | |
| 17:10:58 | 세대 2 재제출 | |
| 17:11:05 | 디스패처 지명 끝(`dispatcher.nominate` 7.0초) | |
| 17:11:13 | eks-a 입장(`relocator.admit` 15.9초, 재제출부터) | |
| 17:11:36 | 세대 2 Pod 3개 Running(17:11:21에는 Pending) | |
| 17:12:00 | 세대 2 첫 지표 샘플 step 208(5초 간격 조회 · 수집 15초라 최대 15초 늦다). step 200에서 재개 | 12분 57초 |
| 17:13:45 | 클럭 제한 해제 · 시험 Pod 삭제 | |

- **실제 이전 시간(발행 → 새 세대가 step을 올림) = 약 1분 55초**(17:10:05 → 17:12:00). 분류기의 가정값 C = 900초의 약 1/8이다
- 잃은 step = 295 − 200 = 95(약 2분 10초 치, 정상 step 1.36초 기준). 이전 시간과 합쳐 약 4분
- step 시간(2분 평균): 주입 전 1.37초 → 주입 중 6.08초 → 세대 2 1.33 ~ 1.36초. 랭크별 계산 시간은 주입 중 랭크 2가 6.51초 · 랭크 0 · 1이 1.13초, 세대 2는 셋 다 1.36 ~ 1.37초
- 새 세대 노드: 랭크 0 = 예비 `…89-138`, 랭크 1 = `…85-113`(옛 랭크 0 노드), 랭크 2 = `…95-109`. 같은 클러스터 안에서 옮겨졌고 격리된 노드는 빠졌다. 옛 랭크 1 노드 `…88-200`은 쓰이지 않았다
- 컨트롤러 용량 검사는 통과했다(옛 실행이 끝났다고 가정하고 센다 — 남은 빈 GPU가 2장이어도 3장 작업이 통과)
- 펜싱 표(DynamoDB): `straggler_migration_count` 1 · `retry_count` 1(17:13:35) → **`approved_step` 300(= 재개 200 + 간격 100)이 승인된 뒤 `retry_count` 0 · `retry_reset_generation` 2**(17:14:43). 복구 횟수 초기화(GPU-308)를 처음 실제로 봤다
- HOLD · 거절 알람 없음. 사건은 1건(알람은 17:10:22 관찰 때 firing, 17:11:06 꺼짐)
- trace `63325887ac97558160b3314980243868`: 분류기 `detect` 600.8초 · `classify` 0.04초 → 컨트롤러 `decide` · `recovery.claim` · `recovery.stop` → relocator `accept` · `stop` · `resubmit` · `admit` → **디스패처 `dispatcher.nominate`**(K8s #121, 처음 보임). `dispatcher.reserve`와 학습 Pod span은 없다
- 못 본 것: 사건 본문의 `straggler_evidence` 값 · 느려진 채 두면 저절로 돌아오는지 · 다른 클러스터로 옮겨지는 경우 · 자리가 없어 HOLD가 되는 경우
- 남은 것: 격리된 노드 `…92-168`은 cordon + `devoops/faulty` 그대로 뒀다(푸는 주체 확인 전). 이 값으로 스트래글러 숫자(지속 600초 · C 900초 · 안전 계수 2)를 재검토한다(ADR-37 · 스키마 · 컨트롤러 검사와 같이)

## 8. ⑥ 컨테이너 메모리 부족 재주입 — 통과 (18:17 ~ 18:21, 분류기 1.60.1)

- 2절에서 빗나간 경우와 「같이 죽은 랭크마다 사건 1건」을 고친 뒤(1.60.1, 18:07 교체) 같은 시험 코드로 2랭크 작업 3개를 냈다
- 격리된 노드 때문에 eks-a 빈 GPU가 모자라 둘째 · 셋째 작업은 eks-b에 떴다

| 작업 | 죽은 시각(커널 줄) | 잡힌 알람 | 발행 | 죽음 → 발행 | 판정 | 사건 |
|---|---|---|---|---|---|---|
| `b70503cd` (eks-a) | 18:18:07.8 | `FailoverPodExit` ×2 (`OOMKilled`) | 18:18:38.57 | 31초 | `app` · `refuse` | 1건, 랭크 0은 `exit.absorbed` |
| `47f6d7bc` (eks-b) | 18:20:03.4 | **`FailoverJobFailed`만** (죽은 Pod가 먼저 지워짐) | 18:20:40.62 | 37초 | `app` · `refuse`, `node` = `…107-238` | 1건 |
| `70aa7508` (eks-b) | 18:20:43.4 | `FailoverPodExit` ×2 (`OOMKilled`) | 18:21:14.65 | 31초 | `app` · `refuse` | 1건, 랭크 1은 `exit.absorbed` |

- **`47f6d7bc`가 2절 2회와 같은 경우다.** 그때는 `restart_in_place` · `node` 없음으로 나가 재시작됐고, 이번에는 커널 로그의 `oom-kill` 줄을 찾아 `refuse`와 그 노드가 나갔다. 사건 본문(`raw.log_line`)은 보지 못했다 — 작업 실패 경로에서 `refuse`와 노드가 같이 나오는 길은 이 줄뿐이다
- 같이 죽은 두 랭크는 사건 1건이 됐다(2절에서는 작업당 2건). Slack `[REJECTED]`는 작업당 1건
- 컨트롤러: 세 사건 모두 `decide` span이 이어졌고 `RecoveryRejected`(`classifier_refuse`)가 발화했다. 새 세대는 없다
- 묶인 랭크의 알람은 켜져 있는 동안 1분마다 다시 와서 분류기 로그 `exit.absorbed`가 반복된다(사건은 안 나간다)
- 시험 코드는 8초 만에 13GiB를 잡는다(학습 시작 → 죽음 약 8초)
