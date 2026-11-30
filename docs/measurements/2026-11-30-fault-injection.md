# 장애 주입 — 첫날 6개: 강제 종료 · 디스크 · 통신 2가지 · 노드 종료 · S3 권한 (GPU-191 · GPU-220)

- 측정: 2026-11-30 12:06 ~ 14:25 KST. EKS `eks-a` · `eks-b`는 오전부터 떠 있었다
- 구성: 클러스터마다 CPU 1대 + GPU 5대(학습 4 · 예비 1, g4dn.xlarge 스팟). 작업은 FSDP 2랭크 · 3100 step · 100 step마다 저장, trainer 1.15.0. 복구 컨트롤러 2.10.2 · relocator · 디스패처 2.12.0
- 범위: 주입 ① · ⑫ · ⑩(버리기) · ⑩(끊기) · ④ · ⑪ 각 1회. 주입마다 작업을 따로 썼다(작업당 자동 복구가 3회까지라서)
- 전제: **복구 컨트롤러 실행 모드**(`mode: execute`), 소비 지연 0, 원인 알람 6종 켜짐
- 방법: 주입은 사람이 `kubectl exec` · `aws` CLI로(절차 `deploy/README.md` 「장애 주입」), 관찰은 Mimir 알람 이력(`ALERTS`) · Loki의 분류기 로그와 작업 Pod 로그 · `kubectl`
- 목적 두 가지: ① · ④ = 자동 복구가 되는가 / ⑩ ~ ⑫ = Xid 없이 죽을 때 **무슨 줄이 남는가**(ADR-45 모델을 붙일지의 갈림길)
- 원문 로그는 레포 밖(`lab/adr45-injection-2026-11-30/raw-*.json`, 주입별 1개)에 보관했다

## 1. 시각표

| 주입 | 작업 · 클러스터 | T0 주입 | T1 원본 신호 | T3 발행 | 감지 T3 − T0 | 잡은 알람 | 분류 · 조치 | 새 세대 | 결과 |
|---|---|---|---|---|---|---|---|---|---|
| ① 워커 `kill -9` | `89f13b76` · eks-a | 12:06:02 | 12:06:07 | 12:06:37.8 | **35.8초** | `FailoverPodExit` | `app` · `restart_in_place` | 12:07:22쯤 Pod, 12:08:15 이전 step 진행 | 옛 노드 2대 그대로, step 200부터 |
| ⑫ `/ckpt` 42G | `16d60026` · eks-a | 12:14:13 | 12:16:25 | 12:17:04 | **171초** | `FailoverJobFailed` | `app`(**틀림**) · `restart_in_place`, `node` 없음 | 12:17:48쯤 Pod, 12:18:14 trainer 시작 | 옛 노드 그대로, step 400부터 |
| ⑩ 버리기(DROP) | `2af544ba` · eks-b | 13:24:04 | 13:39:17 | 13:39:49 | **15분 45초** | `FailoverJobFailed` | `app`(**틀림**) · `restart_in_place` | 13:41:24쯤 Pod, 13:42:15 step 2504 | 옛 노드 그대로, step 2500부터 |
| ⑩ 끊기(REJECT) | `0245e825` · eks-b | 13:45:08 | 13:50:16 | 13:50:49 | **5분 41초** | `FailoverPodExit` | `app`(**틀림**) · `restart_in_place` | 13:51:45 Pod, 13:51:59 승인본 받음 | 옛 노드 그대로, step 500부터 |
| ④ 노드 종료 | `0245e825` 세대 2 · eks-b | 14:03:33 | 14:03:36 | 14:04:34 | **61초** | `FailoverGpuNodeLost` | `infra` · `isolate_migrate`, `correlated` 1 | 14:07:00 예비 노드에 Pod, 14:09:45 step 907 | 죽은 랭크만 예비 노드로, step 900부터 |
| ⑪ S3 Deny | `22ef4b25` · eks-b | 14:17:35 | - | - | 학습 중에는 **감지 없음** | 없음 | - | - | trainer는 계속 학습, 승인만 멈춤 |
| ⑪ 뒤 워커 `kill -9` | 같은 작업 | 14:20:26 | 14:20:34 | 14:21:04 | 38초 | `FailoverPodExit` | `app` · `restart_in_place` | 14:22:02 `ckpt-init` 실패 | **재시작 1회 뒤 HOLD**(14:22:45 `RecoveryHold`) |

- T0 = 주입 명령 앞 `date` 출력, T1 = `gpu.fault`의 `dedup_key` 끝 숫자, T3 = 분류기 로그 `event.published`
- 「새 세대」의 step 시각은 15초 간격 지표의 첫 샘플이라 상한이다. 정확한 재개 시각(T6)은 「장애 복구」 대시보드의 재개 시각 칸으로 확정한다
- 여섯 건 모두 첫 체크포인트 승인 뒤에 주입했고, 주입 시각은 `data.injections`에 넣었다(`kind`: `trainer_kill` · `disk_fill` · `net_drop` · `net_reject` · `node_terminate` · `s3_deny`)
- 사건은 모두 1건씩 나갔다. HOLD는 ⑪에서만, REJECTED는 없었다

## 2. 자동 복구 확인 (① · ④)

### ① 강제 종료 — 기준대로

- 재배치 요청(`recovery-35baedac…`): `action: restartInPlace`, `requestId` = `gpu.fault`의 `event_id`, `spec.nodes` · `status.pinnedNodes` 모두 옛 노드 2대. 새 세대가 옛 노드에 뜬 것은 요청서대로다. `pinnedNodes`는 relocator 2.12.0에도 남아 있다
- 새 세대 trainer 로그 `resumed from step-00000200`. 11/25에 새 세대가 옛 세대 주소를 기다리며 멈추던 문제는 나오지 않았다
- 뒤늦게 온 `FailoverJobFailed`(12:07:15)는 분류기가 `stale_generation`으로 버렸다 → 알람 2개, 사건 1건

### ④ 노드 종료 — v1.49.2 묶기의 첫 실전 통과

| 시각 | 무슨 일 |
|---|---|
| 14:03:33 | 랭크 1 노드(`ip-172-28-110-76`, `i-09e492af4d68bb916`) `terminate-instances` |
| 14:03:55 | 노드 `Ready=false`(14:05:10부터 `Unknown`) |
| 14:04:15 | `FailoverJobFailed` 발화 · `FailoverGpuNodeLost` 대기 |
| 14:04:30 | `FailoverGpuNodeLost` 발화 |
| 14:04:34 | 분류기 `exit.waiting_node_lost`(작업 실패 신호가 노드 사건을 기다림) → `gpu.fault` 1건 발행 |
| 14:07:00 | 예비 노드 `ip-172-28-105-106`에 학습 Pod |
| 14:09:45 | 세대 3 step 907(승인본 900) |
| 14:13쯤 | 노드그룹이 새 학습 노드(`ip-172-28-105-101`)를 띄움 |

- `gpu.fault` 1건: `infra` · `isolate_migrate` · `correlated` 1. 분류기 `absorbed` 2. `enrich.failed nodes_not_ready`는 없었다
- 11/26 시험에서는 작업 실패 신호가 먼저 `restart_in_place`로 나가 죽은 노드에 다시 제출됐다. 이번에는 죽은 랭크만 예비 노드로 갔고 살아 있던 랭크 0은 옛 노드에 남았다
- `FailoverGpuNodeLost`는 노드가 `Unknown`으로 남아 있는 약 7분 동안 계속 울렸지만 사건이 다시 나가지 않았다
- 같은 클러스터의 다른 작업(`22ef4b25`)은 영향이 없었다
- 감지 61초(고치기 전 약 100초). 발행 → step 진행은 약 5분이다. 내역(김성모 확인, 11/30): relocator 19초 + 디스패처가 81초 동안 끊김(같은 때 박기현의 VPN 단절 시험이 겹쳤다) + 예비 노드에 학습 이미지가 없어 새로 받는 데 약 2분. 평소 값으로 보면 안 된다
- 못 본 것: 재배치 요청에 `spec.nodes`가 없는지(그때 관리 클러스터 접속이 끊겼다)

## 3. 원인별로 남는 것 (⑫ · ⑩ · ⑪)

### ⑫ 디스크 — 줄이 아니라 `Evicted`로만 드러난다

- 주입 약 91초 뒤 kubelet이 Pod를 쫓아냈다: Pod `reason: Evicted`, message `Usage of EmptyDir volume "ckpt" exceeds the limit "40Gi"`. trainer 컨테이너는 종료 코드 137 · `ContainerStatusUnknown`
- **`No space left` 줄은 한 줄도 없다.** trainer에 남은 것은 kubelet이 끈 흔적(`SignalException: Process 1 got signal: 15`)뿐이다
- `FailoverPodExit`가 못 잡은 이유: 쫓겨난 Pod에는 `kube_pod_completion_time` 시계열이 없다(룰이 이 지표를 곱한다). `kube_pod_status_reason{reason="Evicted"}`와 `kube_pod_container_status_terminated_reason{reason="ContainerStatusUnknown"}`는 12:16:15 ~ 12:16:30에 있었다
- 그래서 `FailoverJobFailed`가 잡았고 사건의 `node`가 비었다. 컨트롤러는 `node` 없이도 옛 노드에 재시작했다
- 세부 사유(볼륨 한도 · 노드 디스크 · 노드 메모리)는 지표에도 노드 kubelet 로그(`pod is evicted successfully` 3줄)에도 없고 쿠버네티스 이벤트에만 있다. 이벤트는 수집하지 않는다

### ⑩ 통신 — 버리기와 끊기는 줄이 다르고, 둘 다 종료가 5분 늦다

| | 버리기(DROP) | 끊기(REJECT, tcp-reset) |
|---|---|---|
| step 정지 | 즉시(13:24:15) | 즉시(13:45:15) |
| 첫 오류 줄 | 10분 뒤 13:34:07 `Watchdog caught collective operation timeout … Timeout(ms)=600000` | 2초 뒤 13:45:10 `ncclRemoteError … socketProgress: Connection closed by remote peer` |
| 「taking the entire process down」 | 13:34:11 | 13:45:15 |
| 프로세스가 실제로 끝남 | 13:39:12 `exitcode: -6` | 13:50:16 `exitcode: -6` |
| 그 사이 | 약 5분 | 약 5분 |
| 사람용 알람 | `TrainingStalled` 13:36:15 발화 | `TrainingStalled` 13:47:30 대기 |
| 주입 해제 | 13:38:30 | 13:50:40 |

- VPC CNI에서 Pod 사이 통신은 노드 `FORWARD` 체인을 탄다(`GPU191` 체인 패킷 수가 늘었다). 주입 Pod `net-block`은 두 번 다 정상으로 떴고 지워졌다
- **종료 5분 지연**: 「프로세스를 내리겠다」는 줄 뒤 약 5분 동안 `train.py`가 끝나지 않고 Pod는 `Running`으로 남는다. 그동안 학습 지표(:8000)도 안 긁힌다. 해제 시각과는 무관하다(끊기는 해제 24초 전에 끝났다). ①에서도 남은 랭크가 30초 안에 안 끝나 torchrun이 강제로 죽였다(`Unable to shutdown process 62 via 15, forcefully exiting via 9`). 원인은 5절
- 종료 뒤로는 평소처럼 감지 · 복구됐다(종료 → 발행 33 ~ 37초)

### ⑪ S3 권한 — trainer는 모르고, 재시작은 한 번만 헛돈다

- 학습 중: trainer는 죽지 않고 step도 오른다. 두 랭크의 `ckpt-sidecar`가 5초마다 `sidecar.error … S3UploadFailedError … (AccessDenied) when calling the PutObject operation`을 남긴다. 알람은 없었다
- `train_last_checkpoint_step`은 600인데 승인은 500까지였다(이 지표는 승인이 아니라 로컬 저장 기준)
- 워커를 죽인 뒤: 새 세대 `ckpt-init`이 `init.download_failed … (403) when calling the HeadObject operation: Forbidden`(`transient: false`)으로 실패 → 컨트롤러가 세대 3을 만들지 않고 HOLD(`recovery_hold_total` 사유 라벨 `other`, 값 3) → `RecoveryHold` 발화(Slack 수신은 사용자 확인)
- 분류기는 두 번 다 `app` · `restart_in_place`를 냈다(14:21:04 · 14:22:49). 멈춘 것은 컨트롤러다. HOLD 사유와 카운터가 3인 이유는 확인하지 않았다
- 정책은 14:24:47에 지웠고 두 클러스터 역할에 `training-data-access`만 남은 것을 확인했다

## 4. 줄 비교 (ADR-45 갈림길)

trainer 컨테이너 줄을 `normalize()`로 정규화해 주입별로 비교했다(시각 · 호스트 · PID 등을 지운 뒤 같은 줄인지).

| 핵심 줄 | ① 강제 종료 | ⑫ 디스크 | ⑩ 버리기 | ⑩ 끊기 |
|---|---|---|---|---|
| `ncclRemoteError … Connection closed by remote peer` | 있음(남은 랭크) | 있음(남은 랭크) | 없음 | 있음(죽는 랭크) |
| `Watchdog caught collective operation timeout` | 없음 | 없음 | **여기만** | 없음 |
| `exitcode: -9` · `Signal 9 (SIGKILL)` | **여기만** | 없음 | 없음 | 없음 |
| `exitcode: -6` · `Signal 6 (SIGABRT)` | 없음 | 없음 | 있음 | 있음 |
| `Process 1 got signal: 15` | 있음 | 있음 | 없음 | 있음 |

| 원인 | 로그 줄로 가를 수 있나 |
|---|---|
| 통신 무응답 | 된다. trainer 줄 하나로 |
| 통신 끊김 | 줄 하나로는 안 된다. `Connection closed by remote peer`는 「상대 랭크가 사라졌다」는 결과라 강제 종료 · 디스크에서도 나온다. 차이는 누가 어떻게 죽었나다(강제 종료 = 죽은 랭크에 `-9`, NCCL 오류는 다른 랭크 / 끊기 = NCCL 오류를 찍은 그 랭크가 `-6`) |
| S3 권한 | 된다. 다만 trainer가 아니라 `ckpt-sidecar` · `ckpt-init` 컨테이너 줄이다 |
| 디스크 | 안 된다. 줄이 없다 → Pod 상태(`Evicted`)를 보는 룰 |

표본은 주입마다 1회다.

## 5. 예상과 달랐던 것

| 주입 | 예상(코드를 읽고 적은 것) | 실제 |
|---|---|---|
| ⑫ | `Evicted` | 맞음. `FailoverPodExit`가 못 잡는 것은 예상 밖 |
| ⑩ 버리기 | 안 죽고 멈춤 → `TrainingStalled` | 10분 뒤 PyTorch가 스스로 포기하고, 다시 5분 뒤 끝남 |
| ⑩ 끊기 | 곧 `Error` | 오류 줄은 2초, 종료는 5분 뒤 |
| ⑪ | 재시작 3회 뒤 REJECTED | 재시작 1회 뒤 HOLD |

**종료 5분 지연의 원인 = 노드의 코어 덤프 수집이 5분 제한에 걸릴 때까지 프로세스를 붙잡는다** (11/30 14:40쯤 eks-b `ip-172-28-99-220`의 저널에서 확인, ⑩ 버리기 건).

| 노드 시각(UTC) → KST | 저널 줄 |
|---|---|
| 04:34:11 → 13:34:11 | `ANOM_ABEND … comm="pt_nccl_watchdg" exe="/opt/conda/bin/python3.11" sig=6` · `Started systemd-coredump@0-87893-0.service - Process Core Dump` |
| 04:39:11 → 13:39:11 | `systemd-coredump@0-87893-0.service: Service reached runtime time limit. Stopping.` · `Failed with result 'timeout'` · `Consumed 4min 58.519s CPU time` |
| 04:39:12 → 13:39:12 | trainer 컨테이너 종료(trainer 로그의 `exitcode: -6`과 같은 초) |

- 노드(AL2023) `core_pattern` = `|/usr/lib/systemd/systemd-coredump …`, `systemd-coredump@.service`의 `RuntimeMaxSec=5min`. 저장된 덤프는 없다(`/var/lib/systemd/coredump` 비어 있음) → 5분을 쓰고도 덤프는 남지 않는다
- 그래서 두 번 다 「taking the entire process down」 → 종료가 5분 1초였다. 덤프 크기와 무관하게 5분이다
- `SIGABRT`로 스스로 죽는 모든 경우에 붙는다. `SIGKILL`(①) · kubelet의 종료(⑫)에는 없다

## 6. 제안

1. **`Evicted` → `infra` 룰** (구현: GPU-191 별도 PR). 작업 실패 신호를 판정할 때 「그 작업 · 세대의 Pod 중 최근 10분 안에 쫓겨난 것」을 Mimir에 묻고, 있으면 `infra` + 그 노드. 그 노드에 `DiskPressure` · `MemoryPressure`가 있었으면 같은 노드에 다시 띄워도 또 쫓겨나므로 `hold`. 조회식은 이번 데이터로 확인했다(⑫ = 노드 1건 · 압박 없음, ① · ④ = 빈 결과). 노드 압박으로 쫓겨나는 경우는 본 적이 없다. 컨트롤러는 `source: pod` 사건을 다른 노드로 보내지 못하므로(옛 노드 고정 재시작) 그 조치는 한송이와 맞춘다
2. **모델 입력을 「한 줄」에서 「줄 + 종료 코드 · 종료 사유 · 먼저 죽은 랭크」로**, 대상 컨테이너에 `ckpt-sidecar` · `ckpt-init` 포함. 통신 끊김과 강제 종료를 가르려면 필요하다(4절). 모델을 붙이는 단계에서 정한다
3. **종료 5분 지연 없애기**. 원인은 코어 덤프 수집이다(5절). trainer 컨테이너에서 코어 덤프를 끄면(코어 크기 한도 0) 통신 장애를 비롯해 스스로 비정상 종료하는 모든 경우의 감지가 5분 빨라진다. 노드 쪽에서 끄는 방법도 있다(노드 설정 = 인프라). 어느 쪽이든 끈 뒤 ⑩ 끊기를 다시 해 확인한다

## 7. 남은 것

- 재시험: ⑫(1번 구현 뒤 `infra` · `node`가 실리는지) · ⑩ 끊기(코어 덤프를 끈 뒤 종료가 바로 되는지)
- 못 본 것: ④ 재배치 요청의 `spec.nodes` · ⑪ HOLD 사유와 카운터 3. (④ 발행 → 재개 5분의 내역은 2절에 추가)
- ①의 `status.pinnedNodes`는 「고정」이 아니라 「먼저 시도할 노드」 목록이다(김성모 확인). 이름만 옛날 것이고, 그 노드가 안 되면 다른 노드로 간다
- 알람이 없는 구간: 「학습은 도는데 체크포인트 승인이 멈춤」(⑪) · 통신 장애로 멈춘 뒤 `TrainingStalled`까지 약 12분
- `normalize()`가 `Signal 6 (SIGABRT) received by PID 61`의 PID를 지우지 않는다(같은 줄이 PID마다 다른 줄로 세어진다)
- 이날 14:04:00 ~ 14:04:45에 온프레 외부 프로브(1.1.1.1)가 실패했다(④ 직후). `FailoverSiteDown`은 울리지 않았다. 같은 시각 관리 클러스터 worker3 부하가 9까지 올랐고 복구 컨트롤러 Pod 1개가 잠깐 준비 안 됨이었다(복구는 진행됐다). 같은 때 박기현의 VPN 단절 시험이 있었다(김성모 전달). 프로브 실패가 그 시험 때문인지는 확인하지 않았다. worker3 부하는 그 뒤로도 2 ~ 11 사이였는데, 15:34에 노드에서 보니 CPU 사용(4코어 중 약 1.5)과 CPU 대기 비율(17 ~ 19%, 평소 15 ~ 16%)은 그대로였고 부하 숫자만 컸다. 13:40에 뜬 디스패처 2.14.0이 몇 초마다 일을 몰아서 하는 것이 유력하나 확정하지 않았다
- 주입 ② · ③ · ⑤ ~ ⑨는 하지 않았다

## 8. 오후 재시험 · 2회차 · 실제 Xid (16:54 ~ 17:46)

- 달라진 조건: 분류기 1.56.0(쫓겨난 Pod 판정 · trace), trainer에서 코어 덤프 끔(노찬경), 복구 컨트롤러 2.14.0 → 2.15.0
- 작업 2개(`c7d4c678` eks-a · `b2011d47` eks-b, 2랭크)를 세대를 바꿔 가며 썼다. 작업당 자동 복구는 3회까지라 각각 3번 넣었다
- 원문 로그는 `lab/adr45-injection-2026-11-30/round2/`. 주입 시각은 `data.injections`에 넣었다(⑧ 빈 노드 건 · ⑩ 버리기 2회차는 아직)

### 8.1 시각표

| 주입 | 작업 · 세대 | T0 주입 | T3 발행 | 감지 T3 − T0 | 첫날 | 잡은 알람 | 분류 · 조치 | 결과 |
|---|---|---|---|---|---|---|---|---|
| ⑫ 디스크 42G | `c7d4c678` g1 | 16:54:28 | 16:55:36.6 | **68.6초** | 171초 | `FailoverJobFailed` | **`infra`** · `restart_in_place` · **node 실림** | 약 40초 안에 `Evicted`, 옛 노드에서 step 300부터 |
| ⑩ 끊기 (랭크 1 노드) | `b2011d47` g1 | 16:58:17 | 16:59:04.9 | **47.9초** | 5분 41초 | `FailoverPodExit` | `app` · `restart_in_place` | 7초 뒤 오류 줄, 8초 뒤 `exitcode -6`. step 300부터 |
| ① 강제 종료 (랭크 0) | `c7d4c678` g2 | 17:08:51 | 17:09:34.9 | 43.9초 | 35.8초 | `FailoverJobFailed` | `app` · `restart_in_place` | step 700부터 |
| ⑩ 끊기 (랭크 0 노드) | `b2011d47` g2 | 17:09:10 | 17:09:49.9 | 39.9초 | - | `FailoverPodExit` | `app` · `restart_in_place` | step 600부터 |
| ⑧ 실제 Xid (빈 노드) | 작업 없음 | 17:16:49.6 | 17:17:00.8 | **11.2초** | - | `FailoverXidKernel` | `app` · `restart_in_place`, `job_id` 없음 | 컨트롤러 HOLD(`job_identity_unresolved`) |
| ⑧ 실제 Xid (학습 중) | `c7d4c678` g3 | 17:24:53.2 | 17:25:00.8 | **7.6초** | - | `FailoverXidKernel` | `app` · `restart_in_place` | 세대 4, step 1200부터. 17:27:06 복구 완료 판정 |
| ⑩ 버리기 | `b2011d47` g3 | 17:33:38 | 17:44:19.9 | **10분 41초** | 15분 45초 | `FailoverPodExit` | `app` · `restart_in_place` **2건** | 세대 4, step 1400부터 |

- ⑧의 T0은 커널 로그의 Xid 줄 시각이다(주입 명령을 넣은 시각이 아니다)
- 재시작은 모두 옛 노드 2대 그대로였다

### 8.2 확인된 것

- **쫓겨난 Pod 판정(v1.55.0)**: 사건이 `infra`로 나가고 쫓겨난 Pod의 노드가 실렸다. 알람 경로는 그대로 `FailoverJobFailed`다. 감지가 줄어든 것은 이번에 Pod가 더 빨리 쫓겨난 영향이 크다(첫날 약 91초, 이번 약 40초)
- **코어 덤프를 끈 효과**: 「taking the entire process down」 줄에서 종료까지가 5분 1초 → 1초 안. 끊기의 감지가 5분 41초 → 47.9초, 버리기가 15분 45초 → 10분 41초(남은 10분은 PyTorch의 collective 타임아웃이다)
- **커널 로그 경로 Xid 룰의 첫 실전(GPU-218)**

| 시각 | 무슨 일 |
|---|---|
| 17:16:49.638 | `NVRM: GPU at PCI:0000:00:1e: GPU-e34a62f7-…` |
| 17:16:49.639 | `NVRM: GPU Board Serial Number: 1322822029296` |
| 17:16:49.639 | `NVRM: Xid (PCI:0000:00:1e): 43, pid=45097, name=python, channel 0x00000010` |
| 17:17:00.75 | Loki 룰 `FailoverXidKernel` 발화 → Alertmanager(수신자 `classifier`) |
| 17:17:00.79 | `gpu.fault` 발행 |
| 17:17:08 | Mimir 룰 `FailoverXidDcgm` 발화 → 분류기 `duplicate` |

  - 줄은 `NVRM: Xid (PCI:주소): 번호`로 시작한다. 룰의 정규식 · 합성 줄과 같은 모양이다. Xid 1번에 NVRM 줄은 3개, Xid 줄은 1개, 알람도 1개였다
  - 두 경로가 모두 울렸고 사건은 1건이다. 커널 로그 쪽이 약 8초 빨랐다. `dedup_key`의 대상이 GPU UUID로 채워졌다(커널 줄에는 PCI 주소만 있다)
  - Loki ruler → Alertmanager 실제 전송도 이번이 처음이다
  - 학습 중인 GPU에서 낸 Xid(17:24:53)는 작업 · 세대가 실려 `restart_in_place` → 세대 4 재개까지 갔다. Xid를 낸 것은 따로 띄운 프로세스라 학습 프로세스는 죽지 않았고, 컨트롤러가 사건을 보고 재시작시켰다
- **trace(GPU-325)**: 발행한 사건마다 Tempo에 trace가 남았고 `detect` + `classify`가 신호 → 발행 시간과 같았다. 전송 실패 0

| 사건 | `detect` | `classify` | 합 = 신호 → 발행 |
|---|---|---|---|
| ⑫ 디스크 | 28.82초 | 1.77초(대기함) | 30.58초 |
| ⑩ 끊기 | 38.81초 | 0.04초 | 38.85초 |
| ⑧ 빈 노드 | 11.77초 | 0.02초 | 11.79초 |
| ⑧ 학습 중 | 7.77초 | 0.03초 | 7.79초 |

  - 복구 컨트롤러의 span도 같은 trace에 이어진다: `decide` → `recovery.claim` → `recovery.stop` → `recovery.resume` → `recovery.finalize`. ⑧ 학습 중 건은 Xid 17:24:53 → `recovery.finalize` 끝 17:27:08

### 8.3 예상과 달랐던 것 · 새로 본 것

- **⑧ 첫 방법은 Xid를 못 냈다.** 가짜 GPU 주소를 넘기는 방법(`METHOD=mmu`, 기대 Xid 31)은 PyTorch가 주소를 검사해 `The specified pointer resides on host memory and is not registered with any CUDA device`로 거부한다. 범위 밖 인덱스(`METHOD=assert`)가 Xid 43을 냈다
- **두 랭크가 같은 초에 죽으면 사건이 2건 나간다**(⑩ 버리기, 17:44:19.87 · 17:44:19.90). Pod 종료 사건의 중복 제거 대상이 Pod라서다. 컨트롤러는 세대를 한 번만 올렸다. 14:51 · 14:53 팀원 시험에서도 같았다. 고칠지는 정하지 않았다
- **같은 방식으로 다시 넣으면 장애 줄은 글자까지 같다.** 1회차와 다음 회차의 trainer 줄을 정규화해 비교하면 새로 나오는 것은 체크포인트 저장 경고(`FutureWarning`)뿐이다(강제 종료 34종 · 끊기 18종 · 디스크 15종, 모두 장애와 무관). 죽이는 랭크 · 차단하는 노드를 바꾼 것은 정규화하면 차이가 없다 → 모델 데이터로는 같은 방식의 반복이 아니라 방식이 다른 주입이 필요하다
- 빈 노드의 Xid 사건은 `job_id`가 비어 컨트롤러가 HOLD하고 `RecoveryHold`가 울린다. 시험할 때는 학습 중인 노드에서 하거나 HOLD 알림이 오는 것을 미리 알린다
