# 통신 버리기 감지 시간 · 조회 부하 중 장애 · GPU 1대당 부하 · 실제 Xid 43 · `dcgmi` Xid 79 · 스트래글러 (2026-12-14, GPU-421 · GPU-284 · GPU-390)

- 측정: 2026-12-14 09:48 ~ 10:01(1절, EKS 없이) · 12:59 ~ 15:38 KST(2 ~ 7절). EKS는 `eks-a` 하나(12:03에 새로 만듦, CPU `t3.large` 1 + GPU `g4dn.xlarge` 5대 = 학습 4 · 예비 1). `eks-b` · `eks-c`는 꺼짐
- 운영 버전: 분류기 1.78.6 ×2(`stall` · 모델 조치 · 사이트 원인 구분 켜짐) · 복구 컨트롤러 2.39.7(`mode: execute`) · 디스패처 2.39.1 · Backend 1.37.0
- 작업은 master1 투입기(실험 `taerim-29` ~ `taerim-31`), 모두 2랭크 · 데이터셋 `smollm2-wikitext2:2`. 시험 동안 같은 클러스터에 찬경의 `63ea2c9d`(2장)가 계속 돌았고, 5절 때는 다른 사람의 1장짜리 작업(`hold-test-…` · `hold-positive-…`)이 오갔다
- 시각 출처: 분류기 로그(`event.published` · `model.verdict` · `enrich.failed`), Mimir `ALERTS`(5초 간격 조회라 그만큼 늦게 잡힌다) · `train_current_step`(5초 step 범위 조회), Loki(커널 · trainer 줄), 복구 기록(DynamoDB `devoops-prod-recovery`), k6 요약
- 주입 Pod는 기현 틀(`net-block`). 지금 개인 권한(조회 · 주입 역할)으로는 학습 Pod에 `exec`가 안 된다 → `kill -9`는 못 하고, Pod 종료 경로는 통신 끊기(3절)와 `train.py` 장치(5절)로 냈다

## 1. 조회 부하만 (EKS 없이, 09:48 ~ 10:01)

도구 `scripts/k6-query-load.js`. Mimir · Loki의 조회 경로에만 건다(쓰기 · 분류기 웹훅 · Kafka에는 아무것도 안 보냄). 조회문은 분류기 보강 조회 · Backend GPU 현황 · loss 곡선 · Grafana 「GPU」 대시보드에서 그대로 옮겼다. `CLUSTER=onprem-manager`, 기준 시각은 지금.

| 동시 사용자 | 처리량 | 429 | 분류기 조회 | 룰 평가 최대 | Mimir CPU |
|---|---|---|---|---|---|
| 50 | 초당 52건 | 0.01% | 최대 1.5초 | 0.39초 | 47% |
| 100 | 초당 79건 | 1.9% | — | — | — |
| 200 | 초당 약 80건(더 안 오름) | 10.3%(스스로 멈춤) | 중앙 1.0초 · 최대 3.6초(제한 3초 초과) | 1.18초 | 74% |

- 처리량이 초당 약 80건에서 멈춘다. 한도 = Mimir querier `max_concurrent` 8 × 3 + 대기열 `max_outstanding_requests_per_tenant` 100
- 룰 평가 실패 · 건너뜀 0, Pod 재시작 0, 알람 오발 0. 평소 조회량은 초당 0.4건
- Backend GPU 현황의 노드 조회(지표 이름 8개 정규식)만 유독 느리다(50명에서 중앙 1초)

## 2. 통신 버리기 → 학습 멈춤(`stall`) 감지 시간 (README ⑩ 버리기, GPU-284)

대상 `10bee896`(`taerim-29`, 랭크 0 `ip-172-28-73-60` · 랭크 1 `ip-172-28-68-159`). 첫 step 13:01:39, 정상 구간 6분 뒤 랭크 1 노드에서 두 랭크 사이 TCP를 `DROP`.

| 시각 | T0 기준 | 일어난 일 |
|---|---|---|
| 13:08:22 | 0 | 버리기 주입(step 246 · 250). 두 방향 규칙이 다 들어간 것은 13:08:27 |
| 13:08:37 ~ 42 | + 15 ~ 20초 | step이 260에서 멈춤 |
| 13:10:23 | + 121초 | `FailoverTrainingStalled` pending |
| 13:10:34 | **+ 133초** | 사건 `app` · `restart_in_place`(`1d8ee8d15724e9f467b0a4c1854c6c9b`, `dedup_key` `eks-a/10bee896/g1\|stall\|…`) |
| 13:10:39 | + 137초 | firing으로 보임(조회 간격 5초) |
| 13:10:42 | + 140초 | 차단 해제 |
| 13:10:58 | + 156초 | `TrainingNetworkSuspect` pending(firing 전에 꺼짐) |
| 13:13:02 | + 280초 | 세대 2 첫 지표(체크포인트 step 212부터), 같은 노드 2대 |
| 13:13:10 | + 288초 | 컨트롤러 `RECOVERED`(`routing_reason` `training_stalled`) |
| 13:13:17 | **+ 295초** | 세대 2 첫 진행(212 → 222) |

- 12/10 4.2절(113초 · 278초)과 같은 흐름이다. 두 번을 합치면 **통신 버리기 감지 113 ~ 133초, 재개 278 ~ 295초**. `stall`을 켜기 전에는 PyTorch 통신 대기 한도(600초) 때문에 10분 41초 뒤에야 사건이 나갔다(11/30)
- 잃은 step은 48개(260 → 212)

## 3. 조회 부하 중 장애 1건 (GPU-421)

대상 `42e8b5a3`(`taerim-30`, 2절과 같은 노드 2대). k6를 `STAGES=50,100` · `STAGE_SECONDS=240` · `CLUSTER=eks-a` · `JOB=42e8b5a3`으로 13:21:08 ~ 13:29:30에 돌리고, 100명 구간에 들어가고 약 1분 뒤 랭크 1 노드에서 통신 끊기(`REJECT --reject-with tcp-reset`, README ⑩ 끊기)를 넣었다. 부하 없을 때 끊기의 발행은 40 ~ 49초(11/30 · 12/07 · 12/08).

### 3.1 k6 요약

| 항목 | 값 |
|---|---|
| 요청 | 52,966건, 평균 초당 106건 |
| 실패(429) | 전체 8.4%(50명 구간 포함), Mimir 조회 경로 429 최대 초당 24건 |
| 분류기 조회 응답 | 중앙 56 ~ 125ms, 최대 2.1 ~ 2.9초 |
| 룰 평가 | 실패 0 · 건너뜀 0, 최대 0.89초 |

EKS가 켜져 있어 조회가 1절보다 무겁다(1절은 100명에서 1.9%).

### 3.2 장애

| 시각 | T0 기준 | 일어난 일 |
|---|---|---|
| 13:26:33 | 0 | 통신 끊기 주입(규칙 완료 13:26:39) |
| 13:27:06 | + 33초 | `FailoverPodExit` firing. 분류기 `enrich.failed` `what: collector` `HTTP Error 429` |
| 13:27:25 | **+ 52초** | 첫 사건 `app` · **`hold`**(`f84e3a5abe6ec73012f17cbf4ea4fb02`, `fault.held`). `model.applied` `late` |
| 13:27:32 | + 59초 | 차단 해제 |
| 13:27:35 | + 62초 | `enrich.failed` `what: progress` 429 · `model.failed` 시간 초과(30초) |
| 13:27:38 | **+ 65초** | 둘째 사건 `app` · `restart_in_place`(`a669fffd33eece7451b82f40ac1ea433`, `FailoverJobFailed` 경로). `model.applied` `failed` |
| 13:28:45 | + 132초 | 컨트롤러 옛 실행 종료 확인 |
| 13:29:51 | **+ 198초** | `RECOVERED`, 세대 2가 같은 노드에서 step 406부터 |

- **발행 지연은 거의 없다**: 첫 사건 52초(평소 40 ~ 49초)
- **첫 사건이 `hold`로 바뀐다**: 수집 상태 조회(`up{job=~"prometheus-agent|otel-gateway"}`)가 429로 거절되면 분류기는 `collector_healthy: false`로 보고 `hold`를 낸다. 실제 수집기는 정상이었다. 컨트롤러는 HOLD `collector_unhealthy`로 기록하고 Slack `RecoveryHold`가 1건 왔다(이 기록은 HOLD로 남는다)
- **복구는 막히지 않았다**: 13초 뒤 작업 실패 신호가 재시작으로 나가 컨트롤러가 `RETRY_GROUP`으로 진행했다
- 모델은 답을 못 받아 룰대로 나갔다
- **고치지 않는다(사용자 12/14)**. 한계로 적는다: 조회가 초당 약 80건을 넘으면 분류기의 보강 조회가 거절될 수 있고, 그때 첫 판정이 보류로 바뀐다. 50명 구간에서는 장애를 넣지 않았다(조회 응답만 봄)

## 4. GPU 1대당 실제 부하 (13:14쯤, 주입 없음)

eks-a에 학습 작업 2개(2랭크씩)가 도는 상태에서 한 번 조회한 값이다. 발표의 「구성 요소 한계 대비 실제 부하」 계산에 쓴다.

| 항목 | 값 | 조회 |
|---|---|---|
| GPU 노드 1대의 시계열 | 3,724 ~ 4,226 | `count by (node) ({cluster="eks-a", node=~"ip-.*"})` |
| CPU 노드의 시계열 | 6,276 | 위와 같음 |
| eks-a 전체 시계열 | 30,069 | `count({cluster="eks-a"})` |
| 학습 작업 1개(2랭크)의 시계열 | 86 ~ 94 | `count by (job_id) ({cluster="eks-a", job_id!=""})` |
| 한 번 수집의 샘플 수(잡별) | kubelet 12,049 · node-exporter 6,048 · cadvisor 3,959 · KSM 3,259 · kueue 2,410 | `sum by (job) (scrape_samples_post_metric_relabeling{cluster="eks-a"})` |
| 로그 줄 | eks-a 전체 3.0줄/초 · 601바이트/초. 학습 중인 GPU 노드 약 1.0 ~ 1.1줄/초, 쉬는 GPU 노드 0.2 ~ 0.35줄/초 | Loki `sum by (k8s_node_name) (rate({k8s_cluster_name="eks-a"} \| k8s_node_name!="" [5m]))` |
| Kafka | `recovery.action` 2.2건/초 · `job.lifecycle` 0.09건/초 · `gpu.fault` 0 | `sum by (topic) (rate(kafka_topic_partition_current_offset[5m]))` |
| Mimir 전체 수신 | 초당 13,673 샘플(한도 50,000) | `sum(rate(cortex_distributor_received_samples_total[5m]))` |
| Mimir 메모리 시계열 | 653,817(복제 3 합 → 복제 전 약 22만, 한도 60만) | `sum(cortex_ingester_memory_series)` |

- 로그 값은 2절 복구가 낀 5분 구간이라 평소보다 조금 높을 수 있다
- `recovery.action` 초당 2.2건이 무엇인지는 확인하지 않았다
- 어림셈(설정 한도 기준, 장비 한계 아님): 남은 시계열 약 38만 ÷ 30,069 = 같은 크기 EKS 약 12개, ÷ 4,000 = GPU 노드 약 95대. 장비 한계는 쓰기 부하 시험으로 따로 잰다

## 5. 실제 Xid 43 → Pod 재시작 (README ⑧을 `train.py` 장치로)

목적: 하드웨어가 아니라 소프트웨어 쪽 CUDA 오류로 Pod가 죽었을 때의 재시작. 학습 Pod `exec` 없이 내려고, 정상 `train.py`의 `loss_fn`에 「`GENERATION`이 1이고 `JOB_COMPLETION_INDEX`가 1일 때 250번째 호출에서 GPU 범위 밖 인덱스를 한 번 읽는다」만 붙여 투입기 `--train-py`로 제출했다. 세대 2부터는 장치가 꺼진다.

대상 `17b98bbc`(`taerim-31`, 14:09:47 배치: 랭크 0 `ip-172-28-73-60` · 랭크 1 `ip-172-28-68-159`).

| 시각 | T0 기준 | 일어난 일 |
|---|---|---|
| 14:16:30.5 | 0 | trainer `xid43 inject at call 250` → 커널 줄 · trainer 오류 줄(아래 원문) |
| 14:16:31.1 | + 0.6초 | `torchrun` `failed (exitcode: -6)` |
| 14:16:45.8 | **+ 15초** | 사건 `app` · `restart_in_place`(`198d44878e0c6f448514ef9b02f3551b`, `dedup_key` `GPU-04af0e8b-…\|43\|…`, 작업 · 노드 채워짐) |
| 14:16:50 | + 20초 | `FailoverPodExit` firing(별도 사건 없음) |
| 14:17:05 | + 35초 | `model.verdict` `none` 1.0(기록만) |
| 14:17:06 | + 36초 | `FailoverXidDcgm` firing(별도 사건 없음) |
| 14:17:21 | + 51초 | `FailoverJobFailed` firing(별도 사건 없음) |
| 14:18:02 | + 92초 | 세대 2 Pod 생성: 랭크 0 `ip-172-28-68-159` · 랭크 1 예비 `ip-172-28-68-122` |
| 14:20:35 | **+ 245초** | 세대 2 첫 지표(step 202, 승인 체크포인트 200) |
| 14:20:40 | + 250초 | 세대 2 첫 진행(202 → 207) |
| 14:21:10 | + 280초 | 컨트롤러 `RECOVERED`(`RETRY_GROUP`) |

원문:

```
NVRM: GPU at PCI:0000:00:1e: GPU-04af0e8b-960f-b332-fd7c-661807c0180a
NVRM: GPU Board Serial Number: 1563820023846
NVRM: Xid (PCI:0000:00:1e): 43, pid=51791, name=python3.11, channel 0x00000010
```

```
[rank1]:[E1214 05:16:30.272387552 ProcessGroupNCCL.cpp:1595] [PG ID 0 PG GUID 0(default_pg) Rank 1] Process group watchdog thread terminated with exception: CUDA error: device-side assert triggered
```

- **Xid 룰이 이긴다**: 사용자 코드 오류 `refuse` 판정(GPU-356)과 모델 조치(GPU-191)가 들어간 뒤 처음 돌린 것인데, 사건은 Xid 경로의 1건뿐이고 `refuse`는 나오지 않았다. Pod 종료 · 작업 실패 · dcgm 경로 알람은 모두 그 사건에 묶였다
- 감지 15초. 11/30(같은 코드를 `exec`로)은 7.6 ~ 11.2초였다
- **이번 재개 시간은 제자리 재시작 값이 아니다**: 세대 1 Pod가 내려간 사이 다른 사람의 1장짜리 작업(`8607b8df`, `hold-positive-20261214-02`)이 `ip-172-28-73-60`에 배치돼, 한 랭크가 예비 노드로 갔다. 11/30의 약 2분 13초와 그대로 비교하지 않는다. 깨끗한 값은 다른 시험이 없을 때 한 번 더
- 세대 2는 같은 `train.py`로 step 202에서 약 250까지 정상 진행했고(지표 최대 243 · 247, Backend 표시 250), 거기서 내가 중단했다. 장치는 세대 1에서만 켜지므로 세대 2에서는 동작하지 않는다

## 6. `dcgmi` Xid 79 주입 → 노드 격리 · 예비 노드로 이전 (README ③, ADR-54 노드 장애)

14:52에 기현이 주입 역할(solky 세션)에 dcgm-exporter Pod 삭제와 `nv-hostengine` 컨테이너 한정 `exec`를 넣었다(eks-a만). 본체 컨테이너 `exec`는 ValidatingAdmissionPolicy `devoops-solky-dcgm-access`가 거부한다. **권한은 그때 있던 Pod 이름 5개에 묶여 있다** — 없는 이름은 거부되므로 Pod가 다시 만들어지면(주입값을 지우려고 삭제 · 노드 교체 · EKS 재생성) 갱신이 필요하다. `nv-hostengine`은 native sidecar라 `containers`가 아니라 `initContainers`(`restartPolicy: Always`)에 있다.

대상 `8feb60df`(`taerim-32`, 랭크 0 `ip-172-28-73-60` · 랭크 1 `ip-172-28-68-159`). 랭크 1 노드는 5절의 실제 Xid 43이 엔진에 남아 있어, 랭크 0 노드의 `dcgm-exporter-b7g9w`에 넣었다.

```bash
kubectl -n monitoring exec dcgm-exporter-b7g9w -c nv-hostengine -- dcgmi test --inject --gpuid 0 -f 230 -v 79
```

| 시각 | T0 기준 | 일어난 일 |
|---|---|---|
| 15:02:35 | 0 | 주입(step 253 · 252). 엔진 캐시 반영 15:02:38 |
| 15:03:04.9 | **+ 30초** | 사건 `hw` · `isolate_migrate`(`20dc0c659a25cf29a77da7a3cc792c67`, `dedup_key` `GPU-91656390-…\|79\|…`, 작업 · 노드 채워짐) |
| 15:03:09 | + 34초 | `FailoverXidDcgm` firing으로 보임(조회 간격 5초) |
| 15:03:40 | + 65초 | 세대 1 마지막 진행(step 300) |
| 15:03:45 | + 70초 | 노드 `ip-172-28-73-60`에 `devoops/faulty` · 스케줄 차단, 세대 1 Pod 종료 시작 |
| 15:04:36 | + 121초 | 세대 2 Pod 생성: 랭크 0 예비 `ip-172-28-68-122` · 랭크 1 `ip-172-28-68-159`. `FailoverGpuNodeLost` firing(격리 노드, 사건 없음) |
| 15:05:03 | + 148초 | 세대 2 Pod Running |
| 15:05:30 | **+ 175초** | 세대 2 첫 지표(step 206, 승인 체크포인트 200) |
| 15:05:45 | + 190초 | 세대 2 첫 진행(206 → 217) |
| 15:05:47 | + 192초 | 컨트롤러 `RECOVERED`(`QUARANTINE_AND_RETRY`, `routing_reason` `gpu_or_driver_migration`) |

- 사건은 1건이다. 격리된 노드는 검사 없이 인스턴스가 종료됐고(하드웨어 판정), 새 학습 노드 `ip-172-28-75-208`이 15:05쯤 Ready가 됐다. 주입값은 노드와 함께 사라져 따로 지우지 않았다
- 가짜 주입이라 GPU는 멀쩡하다 → 세대 1이 격리 직전까지 step 300까지 더 돌았고, 재개는 승인된 200부터라 약 100 step을 잃었다
- 그사이 `EksGpuNodeQuarantinedLong` · `EksGpuNodesShort` · `RecoveryHeartbeatStale`이 pending까지 갔다(firing 여부는 끝까지 보지 않았다)
- 5절과 달리 다른 사람의 작업이 끼지 않았다. ADR-54 1회차 노드 기준값(감지 중앙값 38초 · 재개 중앙값 267초)과 나란히 놓을 수 있는 1건

## 7. 스트래글러 — GPU 클럭 제한 (README ⑦, ADR-54 스트래글러 1/5)

찬경이 `63ea2c9d`를 잠시 내려 줘서 학습 GPU 4장을 다 썼다. 대상 `59ceea25`(`taerim-34`, 4랭크: 랭크 0 `ip-172-28-78-132` · 랭크 1 `ip-172-28-75-208` · 랭크 2 `ip-172-28-73-228` · 랭크 3 `ip-172-28-68-159`). 첫 step 15:23:07, 정상 구간 6분 49초(랭크 계산 시간 1.34 ~ 1.42초) 뒤 랭크 2 노드에서 `nvidia-smi -lgc 300,300`(기현 틀 `gpu-clock`, 1200 → 300 MHz).

| 시각 | T0 기준 | 일어난 일 |
|---|---|---|
| 15:29:56 | 0 | 클럭 제한 |
| 15:32:25 | + 2분 29초 | 랭크 2 비율 5.78(나머지 0.98 ~ 1.01). 계산 시간 지표가 25 step마다 갱신돼 늦게 오른다 |
| 15:32:43 | + 2분 47초 | `FailoverStraggler` pending |
| 15:35:34.9 | **+ 5분 39초** | 사건 `straggler` · `evacuate_preemptive`(`ac48901d6af4d8a7c9b94b4b1c12890d`, `straggler_evidence` 지속 180초 · 예상 이득 5,077초 · `cause_node` 랭크 2 노드) |
| 15:35:42 | + 5분 46초 | 클럭 해제(`-rgc`) |
| 15:36:06 | + 6분 10초 | 세대 1 마지막 진행(step 320) |
| 15:36:14 | + 6분 18초 | 랭크 2 노드에 `devoops/faulty` · 스케줄 차단, 세대 1 Pod 종료 |
| 15:37:14 | + 7분 18초 | 세대 2 Pod 생성: 예비 `ip-172-28-68-122` + 학습 노드 3대 |
| 15:37:23쯤 | + 7분 27초 | 격리 노드 복귀(`gpu-check` `pass`, 초당 32.75회 · 기준 20) |
| 15:37:56 | **+ 8분 00초** | 세대 2 첫 지표(step 305, 승인 체크포인트 300) |
| 15:38:08 | + 8분 12초 | 컨트롤러 `RECOVERED`(`QUARANTINE_AND_RETRY`, `routing_reason` `straggler_policy_required`) |

- 사건은 1건이다. 세대 1이 내려가며 `FailoverPodExit`가 랭크마다 울렸지만 분류기 로그에 그 작업의 발행은 위 1건뿐
- 감지 5분 39초는 알려진 범위(약 3분 25초 ~ 6분 30초) 안이다. 12/10은 3분 52초였다 — 차이는 느려진 시점이 25 step 갱신 주기의 어디에 걸리느냐다
- 발행 → 세대 2 첫 step 2분 22초(12/10은 4분 46초). 잃은 step 약 15개
- 디스패처 2.39.1(GPU-415: 원래 클러스터에 「일반 + 예비 합쳐 작업 전체가 들어가는지」) 뒤 첫 스트래글러 이전이고, 같은 클러스터의 예비 노드로 갔다
- ADR-54 1회차 스트래글러 기준값(감지 중앙값 323초 · 재개 중앙값 654초)과 나란히: 339초 · 480초

## 8. 남은 것

- GPU-421의 나머지: GPU 노드 10대 동시 종료(eks-a · eks-b 필요) · `docs/classifier.md` 8절 「조회를 잠금 밖으로」 항목 정리
- 5절을 다른 시험이 없을 때 한 번 더(제자리 재시작 값)
- `dcgmi` 주입 권한이 Pod 이름에 묶여 있다(6절) → 라벨로 묶을 수 있는지 기현 답 대기. `eks-b` · `eks-c`는 켜진 뒤 적용
- 스트래글러 4건 더(ADR-54, 12/20까지)
- `data.injections`: 2 · 3절은 #100 `net-drop` · #101 `net-reject`(ADR-54 4종 집계에서 빠짐), 5절은 `xid43_train`(Pod 평균에서 빼고 따로 표시 — 현수), 6절 `xid_inject`, 7절 `gpu_clock_limit`
