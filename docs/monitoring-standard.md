# 모니터링 표준

> 상태 (2026-12-18): 본표(4.1 ~ 4.9)에는 **우리가 실측했거나 벤더 문서 · 팀 결정에 근거가 있는 항목만** 둔다. 실측이 없는 항목은 4.10 「운영하며 추가할 후보」에 두고, 운영하며 값을 재면 본표로 올린다.
> 정본은 Confluence `3. 설계 › 모니터링 표준`, 값과 근거 링크는 이 파일. 룰 파일의 annotation `standard: MON-STD-nn`이 둘을 잇는다.
> 관련: 로드맵 "모니터링 표준 만들기" 절, [장애 이벤트 JSON](fault-event.md).

## 1. 목적과 읽는 법

표준 = **대상 × 지표 × 정상 × 경고 × 위험 × 근거 × 조치**가 한 표에 있고, 모든 알람 룰 · 런북 · 대시보드 패널이 그 표의 번호를 달고 있는 상태.

회사식 운영 기준표와 다른 점 하나: **숫자마다 근거가 있다.**
"CPU 80%"가 아니라 "CPU 80%를 5분 넘기면 데이터 로더가 밀려 스텝 시간이 p50 대비 30% 늘었다(측정일)"처럼, 모든 임계값은 2절의 출처 종류 중 하나와 링크를 가진다. 근거 없는 숫자는 "가설" 열에만 둔다.

## 2. 근거 출처 종류

| 종류 | 뜻 | 채워지는 단계 | 예 |
|---|---|---|---|
| **벤더** | NVIDIA · AWS · Prometheus 공식 문서의 스펙 값 | 지금(뼈대)부터 | `nvidia-smi -q -d TEMPERATURE`의 Slowdown Temp, 스팟 2분 통보, Agent WAL 기본 보존 |
| **기준선** | 데모 Job 설정을 고정하고, 장애 주입 없는 정상 상태 구간(`phase="steady"`)을 **여러 실행에 걸쳐 누적 3시간 이상** 모은 지표별 p50 · p95 · p99 분포. GPU 4장(한 클러스터)이면 충분. 켠 직후 워밍업 10~15분과 주입 구간은 제외. 실행 횟수 · 누적 시간을 함께 기록 | 4주 첫 분포, 6주 재계산 (3단계) | GPU 사용률, 스텝 시간, 체크포인트 저장 시간 |
| **실험** | 부하 · 장애를 일부러 주입해 "어디서 스텝 시간이 꺾이나" 확인한 값 | 5주 (4단계) | stress-ng CPU, `nvidia-smi -lgc` 클럭 제한, tc netem, VPN 단절, dcgmi 주입 |
| **논문 · 트레이스** | 공개 장애 트레이스 · 논문의 빈도 · 분포 | 발표 근거용, 임계값에는 보조 | Llama 3 54일 419회 중단, Philly / Acme 장애 분포 |
| **운영 경험** | exporter 기본 룰 · 커뮤니티 룰 · 일반 운영 관행. 근거가 약하므로 기준선 · 실험으로 대체 대상 | 지금부터, 교체 예정 표시 | postgres_exporter 기본 룰, `absent(up)` 2분, 디스크 80/90% |

기준선을 누적으로 모을 수 있게 학습 Job 지표에 `phase` 라벨(`warmup` = step ≤ warmup_steps · `steady`)을 붙인다 (학습 Job 계측 규약, 노찬경에게 11/05 전달). 주입 구간은 학습 코드가 모르고, 측정 측이 런북(`deploy/README.md`) 「장애 주입」 시각 기록표로 제외한다: **T0 주입 ~ (주입 해제와 T6 새 세대 첫 진행 step 중 늦은 쪽)** (2026-11-05 변경: 이전 `injected` 라벨 계획 폐기. 2026-11-20 변경: Kafka `fault.injection` 토픽 삭제 — 주입은 사람이 CLI로 하고(ADR-33) 그 사건을 내는 곳이 없음. 2026-11-26 변경: 끝을 T5 `job.resumed`에서 T6으로 — `job.resumed`는 새 세대 Pod가 전부 Ready인 때일 뿐이고, 복구의 끝은 새 세대가 마지막 승인 step 다음 step을 실제로 진행한 때다(Data `v_incidents.resumed_at`, GPU-283 · GPU-289)). 모델 · 배치 크기 · 데이터셋이 바뀌면 기준선은 다시 모은다.

## 3. 표 열 정의

| 열 | 규칙 |
|---|---|
| 번호 | `MON-STD-nn` / `SLO-n`. 한 번 붙인 번호는 **재사용 · 재배열 금지**(룰 annotation · 런북 · 패널이 참조). 삭제된 행은 번호를 남기고 "폐기"로 표시 |
| 대상 | GPU · 노드 · 학습 Job · 수집 · 알람 · 네트워크/사이트 · 서비스 · 모니터링 서버 · 플랫폼 |
| 지표 | 실제 지표명 또는 LogQL 대상. 이름이 없는 것은 "계측 필요" |
| 정상 / 경고 / 위험 | **확정된 값만**. 비어 있으면 아직 측정 전 |
| 가설 | 로드맵 · 대화에서 나온 미확정 숫자. 실험의 출발점. 확정되면 값 열로 옮기고 비움 |
| 근거 출처 | 2절의 종류. 확정 뒤에는 링크(측정 노트 · 문서 URL) 추가 |
| 조치 | 이벤트 JSON의 `suggested_action` 8개 값 중 하나, 또는 런북 이름. 자유 문장 금지 |
| 상태 | `확정`(주입 실험 · 실제 장애에서 알람이 울리는 것까지 확인) · `측정 중`(정상 값이나 이력 대조는 있고 경고 · 위험은 아직 가설) · `벤더` · `결정`(팀 결정에 따른 정책) · `후보`(실측 없음, 4.10) · `폐기` |

## 4. 기준표

### 4.1 GPU

GPU 지표 이름은 **dcgm-exporter 4.8.4** 기준이다 (2026-11-16 결정: 4.8.4 고정). 4.9.0부터 기본 지표 23개의 이름과 11개의 단위가 바뀌므로(예: `DCGM_FI_DEV_GPU_TEMP` → `DCGM_FI_DEV_GPU_TEMP_CELSIUS`, 사용률 % → 0~1) 버전을 올리면 이 절을 같이 고친다.

| 번호 | 대상 | 지표 | 정상 | 경고 | 위험 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|---|---|
| MON-STD-01 | GPU | 온도 `DCGM_FI_DEV_GPU_TEMP`. 한계 = `DCGM_FI_DEV_GPU_MAX_OP_TEMP` · `DCGM_FI_DEV_SLOWDOWN_TEMP` (커스텀 CSV에서 켬) | 학습 중 p50 44°C · p95 50°C · 최고 61°C (T4가 보고한 한계 85 / 93°C) | | | 경고 Max Operating Temp 이상 · 위험 Slowdown Temp 이상. 숫자를 룰에 적지 않고 GPU가 보고하는 한계 지표와 비교 (T4 실제 값은 GPU 노드에서 확인) | 벤더 (nvidia-smi 문서 Temperature: Max Operating = 소프트웨어가 클럭을 낮추기 시작, Slowdown = 하드웨어가 낮춤, Shutdown = 꺼짐) + 기준선 + 운영 이력 (2026-11-19 ~ 12-16 EKS 가동 22일 · 학습 중 186.8 GPU·시간, [노트 2절](measurements/2026-12-18-standard-threshold-history.md)) | 클럭 제한 사유 확인 → MON-STD-02 · 08 | 측정 중 (정상은 운영 이력, 경고 · 위험은 가설) |
| MON-STD-02 | GPU | 클럭 제한 사유 `DCGM_EXP_CLOCK_EVENTS_COUNT` (사유별 시계열, 커스텀 CSV에서 켬). 보조 = 누적 감속 시간 `DCGM_FI_DEV_THERMAL_VIOLATION` (ns, T4 지원 여부 확인 필요). `DCGM_FI_DEV_POWER_VIOLATION`은 T4에서 유휴 GPU에도 초당 약 0.8초씩 올라 전력 제한 신호로 쓰지 않는다(2026-11-23 실측) | 학습 중 켜지는 사유는 `power_cap`뿐(표본의 93.5%) · 열 · 하드웨어 감속 사유 0 | | | 정상 = 감속 사유 없음 (Idle 사유는 무시: 학습이 없는 GPU는 항상 켜짐) · 경고 SW Thermal (SW Power Cap은 뺌: T4는 정상 학습 중 93.5%에서 켜져 있어 신호가 안 된다, 2026-12-18) · 위험 HW Slowdown (HW Thermal · HW Power Brake가 같이 켬). 사유 라벨 값은 GPU 노드에서 확인 | 벤더 (nvidia-smi 문서 Clocks Event Reasons: HW Slowdown = 코어 클럭 2배 이상 감소) + 운영 이력 (2026-11-19 ~ 12-16 EKS 가동 22일 · 학습 중 186.8 GPU·시간, [노트 2절](measurements/2026-12-18-standard-threshold-history.md)) | `evacuate_preemptive` 입력 (스트래글러) | 측정 중 (정상은 운영 이력, 경고 · 위험은 가설) |
| MON-STD-03 | GPU | ECC SBE 증가율 `DCGM_FI_DEV_ECC_SBE_AGG_TOTAL` (volatile `_VOL_`은 드라이버 재로드 때 0으로 돌아가 쓰지 않음) · `DCGM_FI_DEV_RETIRED_PENDING` | SBE 1시간 증가 0 · 폐기 대기 0 (누적 값은 GPU에 따라 최대 약 170만 — 증가만 본다) | | | 정상 0/h · 위험 Xid 63 기록 또는 RETIRED_PENDING=1 | 벤더 (XID 문서, nvidia-smi 문서 Page Retirement: 폐기됐지만 아직 차단되지 않은 페이지는 여전히 할당될 수 있다) + 논문 · 트레이스. SBE 빈도는 15장 · 수 시간으로는 분포가 안 나와 기준선 측정 대상 아님 + 운영 이력 (2026-11-20 ~ 12-17 4주, [노트 2절](measurements/2026-12-18-standard-threshold-history.md)) | `evacuate_preemptive` | 측정 중 (정상은 운영 이력, 경고 · 위험은 가설) |
| MON-STD-04 | GPU | XID. 메인 = journald 커널 로그 `NVRM: Xid` (Loki ruler) · 보조 = `DCGM_FI_DEV_XID_ERRORS` (필드 230, 수집 5초) | | | | 경고 앱 코드 Xid 1회 · 위험 HW Xid 1회 | 벤더 (NVIDIA XID Errors 원인 열) | 분류기 룰 테이블 → [fault-event.md 3절](fault-event.md) | 확정 (실제 Xid 43 · 주입 Xid 79로 알람 → 사건 발행까지 확인) |
| MON-STD-05 | GPU | 사용률 · 메모리 `DCGM_FI_DEV_GPU_UTIL` · `DCGM_FI_DEV_FB_USED` (학습 중) | 학습 중 사용률 p50 100% · 0%인 표본 11.5% | | | 경고 사용률 p50 − 2σ 이하 5분 → 분포가 100% 아니면 0%라 σ 방식이 맞지 않는다(2026-12-18). 대체 기준 미정 | 기준선 + 운영 이력 (2026-11-19 ~ 12-16 EKS 가동 22일 · 학습 중 186.8 GPU·시간, [노트 2절](measurements/2026-12-18-standard-threshold-history.md)) | 데이터 공급 병목 점검 런북 | 측정 중 (정상은 운영 이력, 경고 · 위험은 가설) |
| MON-STD-17 | GPU | **폐기 (2026-12-18)**. 원래: NVML 사이드카(NVML 호출 지연 · `nvmlDeviceRegisterEvents` XID 카운터). 사유: 만든 적 없고 Xid는 커널 로그 · dcgm 두 경로(MON-STD-04)로 본다 | | | | | | | 폐기 |

### 4.2 노드

| 번호 | 대상 | 지표 | 정상 | 경고 | 위험 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|---|---|
| MON-STD-06 | GPU 노드 | CPU (g4dn.xlarge 4 vCPU · g4dn.2xlarge 8 vCPU, ADR-25. 사용률은 비율이라 임계값은 공통, 기준선은 타입별로 `kube_node_labels` 조인) `node_cpu_seconds_total` | 학습 중 p50 53% · p95 60% · 80% 초과 0.17% (g4dn.xlarge) | | | 경고 80% 5분 · 위험 95% → 학습이 꺾이는 점을 못 찾음: CPU 100%에서 step + 약 2%(2026-12-03 실험). 80 / 95%는 학습 영향 근거 없음 | 실험 (`stress-ng --cpu 0 --cpu-load N`으로 스텝 시간 꺾이는 점. `--cpu-load`는 워커당 비율이라 x축은 설정값이 아니라 실제 사용률) → [2026-12-03 1회](measurements/2026-12-03-network-degrade-node-load.md) + 운영 이력 (2026-11-19 ~ 12-16 EKS 가동 22일 · 학습 중 186.8 GPU·시간, [노트 2절](measurements/2026-12-18-standard-threshold-history.md)) | 데이터 로더 워커 수 조정 런북 | 측정 중 (정상은 운영 이력, 경고 · 위험은 가설) |
| MON-STD-16 | CPU 노드 | Prometheus Agent WAL 디스크 · `prometheus_agent_*` (WAL 경로 `node_filesystem_avail_bytes`) | | | | WAL 보존 상한 4h = VPN 단절 복구 상한 | 벤더 (Agent WAL 기본 보존 max 4h) + 실험 (VPN 단절) | VPN 점검 런북 | 벤더 (4시간 상한은 Agent 기본값. 우리 실측 없음) |
| MON-STD-24 | Proxmox 호스트 (devoops · pve1~4) | 호스트 OS node-exporter (`job="pve-host"`, 모니터링 클러스터 Agent가 LAN 직접 pull, 설치 · 설정은 `ansible/roles/node_exporter`): `up` · 루트 디스크 `node_filesystem_avail_bytes` · 온도 `node_hwmon_temp_celsius` (CPU `chip=~"platform_coretemp.*"` / NVMe `chip=~"nvme.*"` 분리) | `up` 5/5 · 루트 디스크 사용 12~53% (devoops 53%, 나머지 12~18%) · **CPU 온도 24h 평균 38~49°C · p95 41~53°C** (호스트당 VM 2~3대 가동 기준, 덮개 개폐는 ±2°C로 무관) · **NVMe 평균 22~53°C** (devoops만 50°C대, VM 4대 디스크 쓰기) | | | 호스트 다운 5분 (`up==0`) · 디스크 경고 80% · 위험 90% · **CPU 온도 경고 80°C · 위험 90°C**, 평가는 `avg_over_time([5m])` 또는 `for: 5m` (pve1 · pve3에 하루 19회 1샘플 60~92°C 스파이크가 남아 인스턴트 값 금지) · **NVMe 온도 경고 70°C** | 벤더 (CPU Tjmax 100°C · NVMe 스로틀 70~80°C) + 기준선 **2회 누적 48h** ([1차 2026-11-06 덮개 닫힘 24h](measurements/2026-11-06-pve-host-temp.md) · 2차 2026-11-09~10 덮개 열림 24.1h, 같은 노트 7절) + 운영 경험 (11/02~11/10 pve4 15분 주기 스파이크 = pve4에만 깔린 `prometheus-node-exporter-collectors` 15분 타이머, 11/10 Ansible로 제거 → 11/11 재부팅 뒤에도 0회로 **확정**, 같은 노트 7-4) | 호스트 다운 = 그 위 VM(master·worker·monitoring·kafka·pfsense) 전부 영향 → 인프라 담당 호출 런북 | 측정 중 (정상 확정, 경고 · 위험은 가설) |
| MON-STD-26 | Kafka VM 3대 (.40 ~ .42) · DB VM (.50) · pfSense 2대 (.2 · .3) | 호스트 OS node-exporter (`job="vm-host"` · `job="pfsense-host"`, 모니터링 클러스터 Agent가 LAN 직접 pull, 설치는 `ansible/playbooks/service-vms.yml` · `pfsense.yml`): `up` · 루트 디스크 `node_filesystem_avail_bytes{mountpoint="/"}` (Kafka 로그 · PostgreSQL 데이터가 모두 루트에 있다) | 루트 디스크 사용 3 ~ 7% (2026-11-18) | | | 디스크 경고 80% · 위험 90%, 5분 (룰 `HostDiskWarning` · `HostDiskCritical`. 2026-11-18 사용 3 ~ 7%) · 호스트 다운 5분은 `MonitoringTargetDown` | 운영 경험 (MON-STD-22 · 24와 같은 기준) | Kafka · DB VM = 데이터 담당, pfSense = 인프라 담당 호출 런북 | 측정 중 (정상은 실측 1회, 경고 · 위험은 가설) |

### 4.3 학습 Job

| 번호 | 대상 | 지표 | 정상 | 경고 | 위험 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|---|---|
| MON-STD-08 | 학습 Job | 스트래글러: 랭크별 GPU 계산 시간 `train_rank_compute_seconds` ÷ 랭크 값들의 중앙값 (`quantile by (job_id, generation)`, `on(...) group_left`). 보조 = `train_data_wait_seconds` 같은 식(노드 쪽 원인). **스텝 시간은 FSDP 동기화로 랭크 간 같아 쓰지 않음** ([training-metrics.md 3-1절](training-metrics.md)) | | | | 정상 1.0 ± 측정 · 경고 1.5× 2분 · 위험 2.0×. 원인 알람 `FailoverStraggler`는 **1.5× 3분 지속**(180초, 2026-12-02 GPU-296. 그 전 ADR-37 600초 — 8일 · 학습 27개에서 비율 최대 1.06이라 줄였다, `docs/measurements/2026-12-02-eks-afternoon.md` 6절. 실제 주입에서 T0 → 사건 발행은 약 3분 25초 ~ 6분 30초: 랭크 계산 시간이 25 step마다 갱신돼서다, `docs/measurements/2026-12-04-straggler-again-trainingslow-cpu-node.md` 1.1절 — 분류기가 남은 스텝 × step 시간 차이로 이득을 계산해 옮길지 정한다, classifier.md 3.3절. 최근 3일 정상 작업의 비율 최대 1.03). 분자·분모는 같은 분위수(p50÷p50). A5 promtool 테스트: 정상 랭크 1.00 · 주입 랭크 3.08 | 실험 (클럭 제한 단계별 캘리브레이션) | `evacuate_preemptive` (스트래글러 격리). data_wait만 튀면 노드 문제 → 컨트롤러 힌트 | 확정 (원인 알람 1.5배 · 180초, 클럭 제한 주입. 경고 2분 · 위험 2.0배 선은 가설) |
| MON-STD-09 | 학습 Job | **폐기 (2026-12-18)**. 원래: 체크포인트 저장 시간 · 마지막 저장 경과. 사유: 저장 시간 지표가 없고 룰 · 대시보드도 없다. 사이드카 생존은 MON-STD-28이 본다. 남는 빈틈: 사이드카는 살아 있는데 저장만 오래 안 되는 경우(`train_last_checkpoint_step`으로 룰을 만들 수 있다 — 알림 후보) | | | | | | | 폐기 |
| MON-STD-28 | 학습 Job (ckpt-sidecar 펜싱 하트비트, ADR-44) | 경과 `recovery_fencing_heartbeat_age_seconds{job_id, generation}` · 조회 상태 `recovery_fencing_heartbeat_scrape_success` (복구 컨트롤러 :8080. Pod 3개가 각자 30초마다 `devoops-prod-fencing`을 Scan. 조회 실패 · 60초 넘은 스냅샷이면 success 0이고 age를 내지 않는다). 하트비트는 **rank 0 Pod의 사이드카만** 10초마다 쓴다 → rank 1 ~ 3 노드 장애는 이 지표로 못 본다(Pod 종료 · Xid 몫). **찍기와 읽기는 경로가 다르다**: 찍기 = EKS → DynamoDB Gateway 엔드포인트(AWS 안), 읽기 = 온프레 → pfSense WAN 인터넷 → 온프레 인터넷 장애는 「못 읽음」이지 「멈춤」이 아니다. 학습 중 판정 = trainer가 Running인 Pod의 `label_devoops_job_id` · `label_devoops_generation` (끝난 작업 · 옛 세대 항목은 테이블에 남아도 제외) | 학습 중 경과 p50 12.5초 · p95 27초 | 경고 경과 > 60초가 1분 (룰 `RecoveryHeartbeatStale`. 60초 = 하트비트 10초 × 6, 정상도 10초 + Scan 30초로 최대 약 40초). 사이트 장애 주입 3번에 3번 울림. 한계: 새 세대 시작 직후 1번(2026-12-15, 최대 184초) 멈춤이 아닌데 울렸다 | | 경고 컨트롤러 전부 조회 실패 10분 (룰 `RecoveryHeartbeatReadFailing`. 이 동안 멈춤 알람이 꺼져 있다) — 7일 동안 0번, 읽기 성공 99.99% | ADR-44 + 실험 ([2026-12-16 사이트 장애 3회](measurements/2026-12-16-site-failure-x3.md)) + 운영 이력 (2026-12-14 ~ 16 학습 중 15.6 작업·시간, [노트 4.1절](measurements/2026-12-18-standard-threshold-history.md)) | 하트비트 멈춤 = 데이터 (김현수) · 조회 실패 = 컨트롤러 (한송이) 호출 런북. `gpu.fault`에는 연결하지 않는다 (ADR-44) | 확정 (하트비트 멈춤. 조회 실패 10분은 가설) |
| MON-STD-30 | 학습 Job (진행) | 현재 step `train_current_step{job_id, generation, rank}` (trainer :8000)이 늘고 있는가. 대상 = trainer가 Running인 Pod의 `label_devoops_job_id` · `label_devoops_generation` (MON-STD-28과 같은 판정). 랭크 하나라도 늘면 진행으로 본다. 지표가 아예 안 들어오는 것도 「진행 없음」이다 (복구 뒤 Pod는 전부 Ready인데 학습은 안 도는 경우). **한계**: EKS 수집이 통째로 끊기면(VPN · Agent) 대상도 같이 사라져 안 울린다(사이트 알람 몫) | trainer 시작 뒤 15 ~ 30초 안에 첫 step 증가 · 도중 정체 0초 (2026-11-25 정상 작업 5개, 15초 간격으로 봄) | 진행 없음 5분 (룰 `TrainingStalled`. 「최근 2분 안에 step 변화 없음」이 5분 이어짐 → 멈춘 뒤 약 7분에 운다. 2026-12-08 GPU-284, 그 전 10분) | | 여유가 약 1분이다: 세대 교체 · 사이트 장애 때 이 조건이 3분대까지 이어진다(지표가 끊겨도 마지막 값이 5분 남는다). 4분 아래로는 줄이지 않는다 · 큰 모델 로딩이 긴 학습은 본 적이 없다 | 운영 경험 (2026-11-25 주입 뒤 세대 2 두 개: trainer는 8 ~ 10분 Running인데 step 지표 0건) + 기준선 2회 (같은 날 정상 작업 5개 / 2026-11-23 ~ 12-08 이력에 식을 돌리면 5분 이상 10분 미만으로 이어진 것 12번 — 통신 주입 8 · 그 밖 4(trainer는 Running인데 7 ~ 11분 동안 step이 안 오른 작업, 원인은 따로 안 봄). 4분대는 0번) | 사람 확인 (Slack). `gpu.fault`에는 연결하지 않는다. 볼 것은 `deploy/README.md` 「알람이 울리면」 | 측정 중 (사고 1회 · 이력 대조. 알람을 일부러 울린 실험은 없음) |

### 4.4 수집 파이프라인

| 번호 | 대상 | 지표 | 정상 | 경고 | 위험 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|---|---|
| MON-STD-10 | 수집 | Agent remote_write 큐 · 샘플 누락 `prometheus_remote_storage_*` · Loki ingestion 지연 | 전송 지연 온프레 p99 1초 · EKS p50 2 ~ 4초 · 우리가 쓰는 지표의 실패 샘플 0 | | | 경고 큐 지연 30s · 위험 5분 (VPN을 끊으면 지연이 끊은 시간만큼 오른다: 최대 1,422초. 룰은 아직 없고 대시보드 선만) | 실험 (VPN 단절, [2026-12-11 4회](measurements/2026-12-11-site-vpn-stall.md)) + 운영 이력 (2026-12-11 ~ 18 7일, [노트 4.2절](measurements/2026-12-18-standard-threshold-history.md)) | VPN 점검 런북 · `collector_healthy=false` → `hold` | 측정 중 (정상은 운영 이력, 경고 · 위험은 가설) |
| MON-STD-15 | 수집 (수집 자체가 죽은 경우) | Agent 지표의 부재 `absent_over_time(up{job="prometheus-agent", cluster="<c>"}[2m])` (모니터링 · 관리 클러스터. Agent ×2 중 하나가 죽으면 30초 안에 다른 쪽 것이 저장돼 2분 빈칸은 둘 다 죽었을 때만 생긴다. `absent()`는 Agent 사망 시 stale 마커가 없어 lookback 5분 뒤에야 참(A5 테스트 9m15s vs 6m15s) → 쓰지 않음. EKS는 `FailoverSiteDown`이 본다) · kube-state-metrics 생존 = Agent는 있는데 `up{job="kube-state-metrics"} == 1`이 없음 (모니터링 · 관리 · EKS, 펜싱된 EKS 제외). **왜**: 둘 중 하나가 죽으면 지표가 0이 아니라 사라져 Pod 수 · Pod 종료 · 노드 소실 · HOLD 알람이 같이 조용해진다 | Agent 지표 빈칸 0초 · KSM 빈칸 60초 미만 (2026-11-23 ~ 25, 3일) | | Agent 지표 없음 2분 (= 범위 2m, `for` 없음. 룰 `MonitoringAgentAbsent`) · KSM 없음 · 무응답 5분 (룰 `MonitoringKsmAbsent`) | | 운영 경험 + 기준선 1회 (3일 이력에 식을 돌려 오발화 0건. 교체 예정: 실험) | 모니터링 담당 호출 런북 `deploy/README.md` 「알람이 울리면」. 수집 중단 판정 → 해당 클러스터 `collector_healthy=false` | 측정 중 (이력 대조. 알람을 일부러 울린 실험은 없음) |
| MON-STD-35 | 학습 Job (진행 속도) | 최근 10분 진행 속도 = (`train_current_step` − 10분 전 값) ÷ 600, 그 작업 · 세대가 지금까지 낸 최고 속도(2분 평균의 6시간 최고값)와 견준다. **왜 따로 보나**: 죽지도 멈추지도 않고 아주 느리게 도는 경우는 MON-STD-30(10분째 step 0)에도 스트래글러 판정(랭크 사이 비교, MON-STD-08)에도 안 걸린다. **한계**: 세대가 시작하고 첫 10분은 판정하지 않는다(10분 전 값이 없다) · 6시간 넘게 느리면 기준이 느린 값으로 내려간다 · **전제 = 같은 세대 안에서 step이 줄지 않는다**(재시작은 새 세대. 최근 10일 시계열 186개 중 줄어든 것 0개. 되감기가 생기면 기준이 부풀어 잘못 울린다) | 최고 속도의 0.93배 이상 (2026-12-03 정상 · CPU · 디스크 부하 구간). 스트래글러(GPU 클럭 300 MHz)는 최저 0.22배 | 최고 속도의 1/10 미만 2분 (룰 `TrainingSlow`. 느려진 뒤 약 12분에 운다) | | 1/10 · 2분은 가정이다. 느려지는 다른 원인(저장소 지연 등)을 주입해 본 뒤 다시 본다 | 주입 2회 (2026-12-03 통신 지연 100ms + 손실 10%: step 하나에 11분 · 알람 없음, `docs/measurements/2026-12-03-network-degrade-node-load.md` / 2026-12-04 같은 주입: T0 + 약 11분 24초에 `TrainingSlow` firing, `docs/measurements/2026-12-04-straggler-again-trainingslow-cpu-node.md` 2절) + 기준선 1회 (2026-11-24 ~ 12-03 이력에 식을 돌리면 그 주입 1건만 걸림) | 사람 확인 (Slack). `gpu.fault`에는 연결하지 않는다. 볼 것은 `deploy/README.md` 「알람이 울리면」 | 확정 (통신 지연 주입에서 알람 확인) |
| MON-STD-36 | 학습 Job (랭크 사이 통신 의심) | 기록 `training:silent_stall` = 그 작업 · 세대가 ① step이 0보다 크고 2분 동안 어느 랭크도 안 올랐고 ② 노드가 둘 이상이고 ③ 그 노드들의 GPU 사용률이 전부 90 이상이고 ④ 그 노드들의 송신량이 전부 1 MB/s 미만. **왜 따로 보나**: 통신이 조용히 막히면 로그에 아무 줄도 안 남고 약 10분 40초 뒤 프로세스가 스스로 죽어야 사건이 나간다. MON-STD-30(10분째 step 0)은 그 직전이라 늦고 원인도 말하지 않는다. **한계**: 통신 끊기(`REJECT`)는 바로 죽어서 대상이 아니다 · 같은 노드에 다른 작업이 돌면 그 송신량 때문에 안 걸릴 수 있다 · 랭크가 한 노드에만 있으면 대상이 아니다 | 걸리지 않음 (2026-11-23 ~ 12-07 이력: 통신 주입 5건 밖에서 0건) | 기록이 1분 이어짐 (룰 `TrainingNetworkSuspect`. 멈춘 뒤 약 3분에 운다) | | 1분은 가정이다. 통신이 아닌 이유로 GPU가 돌면서 2분 넘게 step이 멈추는 경우가 있는지(긴 체크포인트 저장 등)는 확인하지 않았다 | 기준선 1회 (2026-11-23 ~ 12-07 이력에 식을 돌리면 통신 주입 5건(버리기 2 · 손실 30% 1 · 지연 + 손실 2)만 걸리고 주입 뒤 약 2분에 켜진다, `docs/classifier.md` 5.3절). + 주입 1회 (2026-12-08 통신 버리기: T0 + 3분 10초에 `TrainingNetworkSuspect` firing, 해제 14초 뒤 꺼짐, `docs/measurements/2026-12-08-model-record-injection-2.md` 5절) | 사람 확인 (Slack). `gpu.fault`에는 연결하지 않는다. 볼 것은 `deploy/README.md` 「알람이 울리면」 | 측정 중 (이력 대조: 통신 주입 5건에서만 걸림. 오탐 확인 남음) |
| MON-STD-37 | 학습 Job (멈춤 → 자동 재시작) | 그 작업 · 세대의 어느 랭크도 `train_current_step`이 안 오른 시간. 조건: 90초 창의 표본이 전부 같은 값 + 그 창에 모든 랭크의 표본 5개 이상(지표가 끊긴 것은 멈춤이 아니다) + 멈추기 전 5분에 3번 이상 올랐다(시작 직후 제외) + 그 90초 내내 모든 랭크가 `train` 단계(`train_stage`, GPU-418 — eval · export · busy는 멈춤이 아니다). **왜 따로 보나**: MON-STD-30 · 36은 사람에게 알릴 뿐이고, 통신이 조용히 막힌 작업은 약 10분 40초 뒤 스스로 죽어야 복구가 시작된다. **한계**: step 하나가 원래 90초를 넘는 학습에서는 잘못 걸린다 · 원인은 가르지 않는다 · 단계 지표가 없는 작업(옛 trainer 이미지)과 `train`이 아닌 단계에서 멈춘 작업은 걸리지 않는다(뒤쪽은 MON-STD-39가 사람에게 알린다) | 30초 넘게 멈춘 적 없음 (2026-11-23 ~ 12-08 작업 · 세대 199개. 통신 주입 구간 · 지표 끊김 · 한 작업의 step 2 → 3 구간 제외) | 90초 (룰 `FailoverTrainingStalled`, `signal: stall`. 마지막으로 오른 뒤 90초에 운다) | | 90초는 지금 학습(SmolLM2, step 1 ~ 2초) 기준이다. 다른 학습(YOLO 등)을 올릴 때 다시 본다 · 60초로 줄일 수 있는지는 켠 뒤 | 기준선 1회 (이력에 식을 돌리면 통신 주입 11번에서만 걸린다, `docs/classifier.md` 3.4절) + 실험 2회 (통신 버리기 → 사건 113초 · 133초, `docs/measurements/2026-12-10-vpn-cut-s3-403-stall.md` 4절 · `2026-12-14-stall-query-load-xid43.md` 2절) + 실험 1회 (학습 중간 150초 쉼이 재시작됨 → 단계 조건의 근거, `2026-12-11-site-vpn-stall.md`) | 분류기 → `gpu.fault`(`source: pod` · `app` · `restart_in_place`, 작업 · 세대마다 1건). 분류기 `ENABLED_SIGNALS`에 `stall`을 넣어야 나간다(2026-12-10부터 켜짐) | 확정 (통신 버리기 주입 → 사건 113 ~ 133초) |
| MON-STD-32 | 수집 (로그 경로: Fluent Bit → OTel 게이트웨이 → Loki) | Fluent Bit 출력 `fluentbit_output_proc_records_total`(보낸 줄) · `fluentbit_output_dropped_records_total` · `fluentbit_output_retries_failed_total`(버림 · 재시도 포기) · Loki 수신 `loki_distributor_lines_received_total`. 지표 경로와 따로라서 지표가 멀쩡해도 로그만 끊길 수 있다. Fluent Bit Pod가 전부 죽으면 지표 자체가 없다 → MON-STD-31 | 버림 · 재시도 포기 0 · 보낸 줄 관리 약 26줄/초 · 모니터링 약 6줄/초 (3일 최저 12 · 3줄/초) · Loki 수신 약 37줄/초 (3일 최저 1.8줄/초) (2026-11-23 ~ 25) | 버림 또는 재시도 포기 > 0 (10분 증가, 룰 `LogShippingDropping`) · 보낸 줄 10분 평균 0이 10분 (룰 `LogShippingStopped`. 펜싱된 EKS 제외. 끊긴 뒤 약 20분에 운다) | Loki 수신 10분 평균 0이 10분 (룰 `LokiIngestStopped`) | 20분 → 더 짧게: 로그가 드문 시간대(새벽 · EKS 유휴)의 최저 유입을 더 본 뒤 | 기준선 1회 (3일 이력에 식을 돌려 오발화 0건. 펜싱 제외가 없으면 EKS를 끌 때 7 ~ 8분 0이 된다) | 모니터링 담당 호출 런북 `deploy/README.md` 「알람이 울리면」. `gpu.fault`에는 연결하지 않는다 | 측정 중 (이력 대조. 알람을 일부러 울린 실험은 없음) |

### 4.5 알람 · 분류

| 번호 | 대상 | 지표 | 정상 | 경고 | 위험 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|---|---|
| MON-STD-11 | 알람 | 감지 지연 (주입 → 컨트롤러의 Kafka `gpu.fault` 소비, Tempo span) | 주입 → 사건 발행 중앙값: Pod 12.8초 · 노드 33.5초 · 통신 버리기 113 ~ 133초 · 클러스터 138초 · 스트래글러 310초 | | | 경고 p95 측정값 × 1.5 (종류마다 2 ~ 8건이라 p95 미산출. 한 숫자가 아니라 종류별로 둬야 한다) | 실험 (주입 26건 2026-12-10 ~ 16, [노트 5절](measurements/2026-12-18-standard-threshold-history.md)) | 룰 `for` · Alertmanager `group_wait` 조정 | 측정 중 (종류별 값 있음, 경고는 가설) |
| MON-STD-21 | 매니저 | Kueue 대기 Workload 수 `kueue_pending_workloads` · 컨트롤러 결정 지연 (`decide` span) | 대기 평소 최고 10 (부하 테스트 때 500) | | | | 기준선 + 트레이스 (Tempo) + 운영 이력 (2026-11-20 ~ 12-17 4주, [노트 3절](measurements/2026-12-18-standard-threshold-history.md)) | 스케줄링 (김성모) · 컨트롤러 (한송이) 호출 런북 | 측정 중 (정상은 운영 이력, 경고 · 위험 없음) |
| MON-STD-25 | 복구 컨트롤러 | HOLD 판정 수 `recovery_hold_total{job_id, reason}` (platform/recovery-controller :8080, 새 HOLD 1회당 +1, 전역 Watchdog HOLD는 `job_id=""`) · 거절 판정 수 `recovery_rejected_total{job_id, reason}`(새 REJECTED 1회당 +1, `reason` = `classifier_refuse` · `retry_limit_reached` · `config_mismatch` · `registration_missing` · `other`, 룰 방식 · 한계는 HOLD와 같음). 첫 HOLD는 시계열이 값 1로 태어나 `increase()`가 0 → 룰은 증가 **또는** 새 시계열(직전 1시간 샘플 없음) **또는** 최근 1시간 안에 재시작한 프로세스(`process_start_time_seconds`)의 새 시계열. **한계**: HOLD 뒤 수집 주기(15초) 안에 컨트롤러가 죽으면 알람 없음(지표 방식의 한계, 기록은 DynamoDB · Kafka `recovery.held`에 남음) · 알람은 발생만 알리고 미처리 건수는 모름 → 둘 다 Grafana HOLD 목록 패널로 보완 | | | | 위험 새 HOLD 1건 · 새 거절 1건 (`for` 없음, 약 5분 발화. 꺼짐 = 해결 아님 → resolved 알림 안 보냄) | 운영 경험 (11/11 회의 결정: HOLD는 전부 사람 확인. 거절은 다시 시도하지 않고 끝난 것이라 같게 봄, 11/29) | 컨트롤러 (한송이) 호출 런북. `reason`별 대응은 컨트롤러 문서 | 결정 (11/11 회의: HOLD · 거절은 1건이면 사람 확인. 임계값이 아니라 정책) |
| MON-STD-29 | 복구 컨트롤러 자체 (관리 클러스터 `platform/recovery-controller`, Pod ×3) | Ready 수 `kube_deployment_status_replicas_available` (KSM) · 재시작 `kube_pod_container_status_restarts_total` (Pod 3개의 15분 증가 합) · `gpu.fault` 소비 지연 `kafka_consumergroup_lag{consumergroup="recovery-controller-v1", topic="gpu.fault"}` (kafka_exporter, 커밋한 적 없는 파티션의 -1은 제외). **한계**: 소비 지연은 kafka_exporter가 죽으면 같이 안 보인다(`MonitoringTargetDown` 몫) | Ready 3 · 재시작 0 · 소비 지연 0 (2026-11-25, 사건 하나는 몇 초 안에 읽는다) | 15분 동안 재시작 합계 3번 이상 (룰 `RecoveryControllerRestarting`. 3 = Pod 3개가 한 바퀴. 버전 교체는 새 Pod라 안 는다) | Ready 0개 2분 (룰 `RecoveryControllerDown`) · `gpu.fault` 소비 지연 > 0이 5분 (룰 `RecoveryControllerStuck`) | 5분 · 3번은 사고 기록에 맞춘 값 → 실제 복구가 도는 동안의 소비 지연 · 재시작을 본 뒤 조정 | 운영 경험 (2026-11-24 ~ 25 사고 기록: 못 읽는 사건 하나로 17시간 동안 15분마다 재시작 6 ~ 9번 · 소비 지연 1 · 11/25 11:00 CrashLoop로 Ready 0. 세 경우 모두 알람이 없었다) | 컨트롤러 (한송이) 호출 런북 `deploy/README.md` 「알람이 울리면」. 컨트롤러가 멈추면 `gpu.fault`가 나가도 복구가 시작되지 않는다 | 측정 중 (사고 이력 대조. 알람을 일부러 울린 실험은 없음) |

### 4.6 네트워크 · 사이트

| 번호 | 대상 | 지표 | 정상 | 경고 | 위험 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|---|---|
| MON-STD-18 | 사이트 (EKS 전체 소실 · VPN 단절 구분) | 감지 = 그 EKS의 Prometheus Agent 지표가 2분째 안 옴 (`up{job="prometheus-agent"}`, 룰 `FailoverSiteDown`. 펜싱된 EKS와, 온프레 인터넷 프로브가 최근 10분 안에 실패한 때는 뺀다). 원인 구분 = `site-evidence-exporter`가 15초마다 AWS EC2 API로 읽는 `site_evidence_vpn_tunnels_up` · `site_evidence_instances_running{eks_cluster}` (인터넷 경로라 VPN 터널을 타지 않는다. pfSense · 회선은 VPN과 같이 쓰므로 물리적으로 독립은 아니다). 이 조회가 멈춘 경우는 MON-STD-27 `SiteEvidenceStale`, 하트비트는 MON-STD-28 | 터널 2/2 UP · Agent 지표 공백은 CPU 노드 교체 때 96초 (2026-12-04, 2분 기준 아래) |  | Agent 지표 없음 2분 → 사건 (`for` 없음). 터널 UP + 정상 인스턴스 0 = `site` / 터널 전부 DOWN + 인스턴스 정상 = `network` / 그 밖 · AWS 조회 실패 = 원인 모름 | 2분을 줄일지는 정하지 않았다 (100초 아래로 내리면 CPU 노드 교체 96초가 오탐이 된다) | 실험: 사이트 장애(인스턴스 전체 종료) 4회 — 사건 발행 131 ~ 139초, 전부 `site` · `fence_evacuate` 1건, 새 세대 첫 진행 step 6분 30초 ~ 7분 30초 ([2026-12-11 1회](measurements/2026-12-11-site-vpn-stall.md) · [2026-12-16 3회](measurements/2026-12-16-site-failure-x3.md)). VPN 터널 끊기 4회 — 앞 회차에서 분류기 버그 3개를 고쳤고, 고친 뒤에는 끊김 + 2분 22초에 `network` · `hold`, 다시 붙은 뒤 36초에 정상화 ([2026-12-11 2절](measurements/2026-12-11-site-vpn-stall.md)). AWS 반영: 인스턴스 0은 20초, 터널 0은 56초 (각 1회) | `fence_evacuate` (EKS 소실) · `hold` (VPN 단절 · 원인 모름). 판정 정본은 [classifier.md 10절](classifier.md) | 확정 (사이트 장애 4회 · VPN 끊기 4회. 온프레 인터넷이 끊긴 동안 난 사이트 장애는 구분하지 못한다) |
| MON-STD-19 | 인프라 | 스팟 중단 통보 (IMDS `instance-action` → spot-notice-exporter `spot_interruption_notice_timestamp_seconds`, 룰 `FailoverSpotNotice`, GPU-219. 2026-12-01 실제 회수: 빈 노드 4건에서 통보 → 발행 30초, 학습 중인 노드 3건에서 24 ~ 37초 · `moveToSpare`로 재개. FIS 주입은 하지 않았다). 재조정 권고(`spot_rebalance_recommendation_timestamp_seconds`)는 기준 · 알람 없이 수집만 한다 — 분류기가 원인을 가릴 때 본다 | | | | 통보 즉시 위험 (회수까지 2분) | 벤더 (AWS 스팟 2분 규칙) | `evacuate_preemptive` | 확정 (실제 회수 7건. FIS 주입은 없음) |

### 4.7 서비스 층

| 번호 | 대상 | 지표 | 정상 | 경고 | 위험 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|---|---|
| MON-STD-12 | Job API | **폐기 (2026-12-18)**. 원래: Job API RED(5xx 비율 · 지연 p95, Backend 계측). 사유: Backend 계측이 없다. 5xx는 MON-STD-40(Traefik 지표)이 본다. 남는 빈틈: 느려지기만 하는 경우 | | | | | | | 폐기 |
| MON-STD-13 | PostgreSQL (DB VM 172.30.0.50, 데이터베이스 `gpuf_data`) | `pg_up` · 연결 수 `pg_stat_activity_count` ÷ `pg_settings_max_connections` (postgres_exporter, 모니터링 클러스터 Pod ×1, `job="postgres-exporter"`). VM 디스크는 MON-STD-26 | 연결 p99 9 ~ 17% · 평소 최고 16% (부하 테스트 때 74%) | | | 위험 `pg_up == 0` 2분 (룰 `PostgresDown`) · 경고 연결 80% (룰 없음, 대시보드 타일 색만) | 운영 경험 (postgres_exporter 기본값) + 기준선 + 운영 이력 (2026-11-20 ~ 12-17 4주, [노트 3절](measurements/2026-12-18-standard-threshold-history.md)) | DB 런북 (김현수) | 측정 중 (정상은 운영 이력, 경고 · 위험은 가설) |
| MON-STD-14 | 결과 제공 | **폐기 (2026-12-18)**. 원래: 결과물 업로드 실패 · 다운로드 오류. 사유: 계측이 없다. 시작 단계의 S3 403은 복구 컨트롤러가 HOLD로 잡는다. 남는 빈틈: 학습 도중 업로드 실패 | | | | | | | 폐기 |
| MON-STD-23 | Kafka (브로커 3대 172.30.0.40 ~ .42, KRaft 컨트롤러 겸함, 2주차 도입 ADR-7 · 8) | 브로커 지표 JMX Exporter(김현수, :7071, `job="kafka-jmx"`) + consumer lag `kafka_consumergroup_lag` (kafka_exporter, 모니터링 클러스터 Pod ×1). 그룹: 복구 컨트롤러 · 수집기 `data-collector` | 수집기 lag: `recovery.action` p99 0 ~ 96 · 최고 581, 그 밖 토픽 최고 2 | | | 경고 `data-collector` 토픽별 lag 합 > 1000 10분 (룰 `CollectorLagHigh`. 1000은 임시값, 2026-11-18 평소 0 → 실험에서 평소 lag을 본 뒤 조정. 커밋한 적 없는 파티션의 -1은 제외) · 위험 브로커 `up{job="kafka-jmx"} == 0` 1분 (룰 `KafkaBrokerDown`, 브로커마다. 2026-11-12 확인: 브로커 3대 · 파티션 복제 3벌이라 한 대 사망은 흐름을 끊지 않는다 → 「한 대 = 경고 · 두 대 = 위험」으로 나눌지 재검토) | 운영 경험 (kafka_exporter 기본 룰) + 운영 이력 (2026-11-20 ~ 12-17 4주, [노트 3절](measurements/2026-12-18-standard-threshold-history.md)) | 데이터 담당 호출 런북. 컨트롤러 lag 증가 = 복구 지연 | 측정 중 (정상은 운영 이력, 경고 · 위험은 가설) |
| MON-STD-40 | 웹 서비스 (관리 클러스터 Traefik 뒤 `platform-*`: Frontend → Backend, GPU-421) | 5xx 응답 수 `traefik_service_requests_total{service=~"platform-.*", code=~"5.."}`의 10분 증가량, 서비스마다. **왜**: Pod는 Ready인데 특정 경로만 5xx인 경우는 다른 알람에 안 걸린다. **한계**: 요청이 있어야 보인다(아무도 그 화면을 안 열면 조용하다) · 건수 기준이라 사용자가 늘면 기준을 다시 본다 · 어느 경로인지는 모른다(Traefik 지표에 경로 없음 → Backend 로그) | 0건. 한 건씩 튄 502가 7일에 3번 (2026-12-10 ~ 17) | 10분에 5건 이상이 10분 이어짐 (룰 `ServiceHttp5xx`) | | 5건 · 10분은 가정이다 | 운영 경험 1회 (2026-12-16 14:05 ~ 12-17 09:25 `/api/jobs` 502 약 19시간, 알람 없음 → 부하 시험에서 발견, `docs/measurements/2026-12-16-onprem-capacity.md` 6절) + 기준선 1회 (최근 7일 이력에 식을 돌리면 그 구간과 12/14 10:35의 503 40분만 걸린다) | 서비스 담당 확인 (Slack). 볼 것은 `deploy/README.md` 「알람이 울리면」 | 측정 중 (사고 1회 뒤 만든 룰) |
| MON-STD-31 | 워크로드 Pod 수 (관리 · 모니터링 클러스터 전체, EKS) | 원하는 수 대 Ready 수 (KSM): Deployment `kube_deployment_status_replicas_available` ÷ `_spec_replicas` · StatefulSet `kube_statefulset_status_replicas_ready` ÷ `_replicas` · DaemonSet `kube_daemonset_status_number_ready` ÷ `_desired_number_scheduled`. **왜 따로 보나**: `up == 0`(`MonitoringTargetDown`)은 Pod가 지워지거나 0개가 되면 시계열이 사라져 울지 않고, dispatcher · relocator · collector · job-watcher · jobset-controller · backend는 지표를 긁지도 않는다. 모니터링 클러스터 `monitoring` 네임스페이스는 MON-STD-22 룰, 복구 컨트롤러 0개는 MON-STD-29 룰이 본다 | 전부 원하는 수 (2026-11-25) | 원하는 수보다 적음 10분 (룰 `WorkloadReplicasDegraded`. 관리 · 모니터링 클러스터의 Deployment · StatefulSet. DaemonSet · EKS는 「적음」을 안 본다: 노드 하나가 빠지면 DaemonSet마다 울고 그 경우는 `MonitoringTargetDown` · `FailoverGpuNodeLost` 몫) | Ready 0개 2분 (룰 `WorkloadDown`. DaemonSet 포함) · EKS Ready 0개 5분 (룰 `EksWorkloadDown`. 펜싱된 EKS 제외, 5분 = 켠 직후 Pod가 뜨는 시간) | | 운영 경험 (MON-STD-22와 같은 기준) + 기준선 1회 (2026-11-23 ~ 25 이력에 식을 돌리면 복구 컨트롤러 사고 2번만 걸리고 배포 · EKS 켜고 끄기는 안 걸림) | 그 워크로드 담당 호출 (platform = 서비스 · 스케줄링 · 복구, data-system = 데이터, 그 밖 = 인프라) 런북 `deploy/README.md` 「알람이 울리면」 | 측정 중 (이력 대조. 알람을 일부러 울린 실험은 없음) |
| MON-STD-33 | EKS GPU 노드 수 (클러스터마다 5대 = 학습 4 + 예비 1) | Ready이고 GPU가 잡힌 노드 수 (KSM): `kube_node_status_condition{condition="Ready", status="true"}` == 1 인 노드 중 `kube_node_status_allocatable{resource="nvidia_com_gpu"}` > 0. 노드가 하나도 없으면 KSM이 긁히는 클러스터에 0을 채운다. **왜 따로 보나**: 스팟이 회수되면 노드그룹이 새 노드를 요청하지만 스팟 용량이 없으면 못 채운 채로 남는다. `FailoverGpuNodeLost`는 사라지는 순간만 보고, 「모자란 채로 유지」는 보는 것이 없었다 | 5대 | 5대 미만 10분 (룰 `EksGpuNodesShort`. 펜싱된 EKS 제외, 10분 = 회수 뒤 정상 보충 · 켠 직후에는 안 울리게) | | 10분은 가정이다. 정상 보충에 걸리는 시간을 실측해 줄이거나 늘린다 | 사고 1회 (2026-12-01 eks-b: 09:42 ~ 09:49 스팟 4대 회수 뒤 `UnfulfillableCapacity`로 1대만 남음. 그날 이력에 식을 돌리면 09:44부터 걸리고 켠 직후에는 안 걸림) | 인프라 담당(박기현) 호출. 런북 `deploy/README.md` 「알람이 울리면」 | 측정 중 (사고 1회 이력 대조) |
| MON-STD-34 | EKS GPU 노드 격리 (relocator가 붙이는 cordon + `devoops/faulty=true:NoSchedule`) | 격리 표시가 붙은 노드 (KSM): `kube_node_spec_taint{key="devoops/faulty"}`. **왜 따로 보나**: 격리 표시는 누가 떼기 전까지 남는데 떼는 로직이 아직 없다. 격리된 노드는 Ready라 MON-STD-33(노드 수)에 안 걸리고, 디스패처는 그 노드를 빈 자리에서 빼므로 GPU 한 장이 조용히 줄어든다 | 격리된 노드 없음 | 격리 10분 지속 (룰 `EksGpuNodeQuarantinedLong`. 펜싱된 EKS 제외) | | 10분은 가정이다. 자동 복귀(GPU-341)가 붙으면 실제로 풀리는 데 걸리는 시간을 재서 정한다. 격리 원인은 relocator가 노드 주석 `devoops/faulty-reason`에 남기면 문구에 실린다(`kube_node_annotations`, 주석이 없으면 「원인 미기록」). 검사 Job 결과 = `kube_job_status_succeeded` · `kube_job_status_failed{reason}`(`job_name=~"gpu-check-.*"`), 느림 · 오류 구분과 초당 횟수는 검사 로그 한 줄(GPU-335, 실제 GPU에서는 미검증) | 사고 2회 (2026-11-30 eks-a 15:46 ~ 18:31 165분 · 2026-12-01 eks-a 17:11 ~ 18:25 74분, 둘 다 사람이 풀 때까지 남음). 이틀 치 이력에 식을 돌리면 이 둘만 걸리고, 스팟으로 회수된 격리 노드 2대(6분 뒤 사라짐)는 안 걸림 | 원인 확인 뒤 사람이 푼다. 런북 `deploy/README.md` 「알람이 울리면」 | 측정 중 (사고 2회 이력 대조) |

### 4.8 모니터링 서버 자체

| 번호 | 대상 | 지표 | 정상 | 경고 | 위험 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|---|---|
| MON-STD-27 | 분류기 (모니터링 클러스터 `monitoring/classifier`, Pod ×2 = 대장 1 + 대기 1) | 처리 중 `classifier_leader` (1 = Lease를 잡고 기억 복원을 끝낸 대장. Agent가 Pod를 찾아 긁는다. Pod가 없으면 시계열 자체가 없어 `absent(classifier_leader == 1)`로 본다) · 대장의 `classifier_lifecycle_healthy` (`job.lifecycle`을 읽고 있는가. 대기 쪽은 읽지 않아 늘 0이라 대장만 본다. 0이면 Pod 종료 신호가 전부 `hold`, 메시지 반영 실패로 0이 되면 재시작 전까지 안 돌아온다) | `up` 1 · `classifier_lifecycle_healthy` 1 (2026-11-19, Pod ×1 때) · 대장 공백 7일에 2번, 최대 30초 (2026-12-11 ~ 18, Pod ×2) | | | 위험 대장 없음(Pod 없음 · 긁기 실패 포함) 3분 (룰 `ClassifierDown`. 3분 = 대장 교체 · Agent 재시작 구간에 안 울리게 둔 여유) · 위험 대장의 `classifier_lifecycle_healthy == 0` 2분 (룰 `ClassifierLifecycleUnhealthy`) | 운영 경험 (교체 예정: EKS 테스트에서 버전 올리기 · 브로커 재시작 때 끊기는 시간 실측) + 운영 이력 (7일, [노트 4.3절](measurements/2026-12-18-standard-threshold-history.md)) | 분류기 런북 `deploy/README.md` 「알람이 울리면」. 분류기가 멈추면 `gpu.fault`가 안 나가 자동 복구가 시작되지 않는다 | 측정 중 (공백은 운영 이력, 분류기를 일부러 멈춘 실험은 없음) |

### 4.9 플랫폼 SLO

| 번호 | 대상 | 지표 (SLI) | 목표 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|
| SLO-1 | 플랫폼 | 감지 지연 p95 (주입 → 컨트롤러 Kafka 소비) | | 4~5주 측정 뒤 결정 → 한 숫자로 못 묶는다: 종류별 중앙 12.8초(Pod) ~ 310초(스트래글러). 종류별 목표로 나눌 것 | 실험 (주입 26건, [노트 5절](measurements/2026-12-18-standard-threshold-history.md)) | burn-rate 알람 | 측정 중 |
| SLO-2 | 플랫폼 | 수집 가용성 (`up` · 샘플 누락) | | 99.5% — 실측 7일: 온프레 99.86 ~ 99.99% · EKS 98.95 ~ 99.21%. EKS는 종료된 노드가 `up = 0`으로 남는 몫이 섞여 있어 끈 노드를 빼는 식이 먼저 필요 | 기준선 → 운영 이력 (2026-12-11 ~ 18, [노트 4.4절](measurements/2026-12-18-standard-threshold-history.md)) | burn-rate 알람 | 측정 중 |
| SLO-4 (후보) | 서비스 | **폐기 (2026-12-18)**. 원래: Job API 가용성(blackbox + 5xx). 사유: MON-STD-12와 같다 | | | | | 폐기 |

### 4.10 운영하며 추가할 후보

값에 우리 실측이 없어 본표에서 뺀 항목이다. 번호 · 룰 · 대시보드 연결은 그대로이고 알람도 그대로 돈다. 정상 값을 재거나 알람이 실제 장애에서 울리는 것을 확인하면 본표로 올린다.

| 번호 | 대상 | 지표 | 정상 | 경고 | 위험 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|---|---|
| MON-STD-07 | GPU 노드 | 메모리 · 디스크 · 네트워크 `node_memory_*` · `node_filesystem_*` · `node_network_*` | | | | 위험 디스크 90% | 기준선 + 운영 경험 | 체크포인트 로컬 쓰기 실패 예방 런북 | 후보 |
| MON-STD-20 | 학습 Job | Pod 종료 코드 `kube_pod_container_status_last_terminated_reason` · `_exitcode`. exit 0 · 펜싱 · 사용자 취소는 제외. 펜싱 · 취소는 종료 코드가 아니라 `job.lifecycle`로 구분 (ADR-43, 옛 exit 75는 없어짐) | | | | | 운영 경험 (kube-state-metrics 문서) | 분류기 입력 (`restart_in_place` vs `refuse` 구분) | 후보 |
| MON-STD-22 | 모니터링 클러스터 (11/09 VM → k8s 3노드, ADR-18) | 노드 디스크 (Mimir · Loki · Tempo PVC, 30일 보존) `MonitoringNodeDisk*` · Alertmanager Watchdog 데드맨 수신 · 스크레이프 대상 `MonitoringTargetDown` · 매니저 CronJob 프로브 | | | | 디스크 경고 80% · 위험 90% · Watchdog 미수신 5분 | 운영 경험 + 용량 계산 (6주 10GB 미만 추정) | 모니터링 클러스터 복구 런북 `deploy/README.md` (부 담당이 재설치 가능하게) | 후보 |
| MON-STD-38 | 수집기 거부 사건 (데이터 DB `data.event_rejects`, GPU-407) | 수집기가 형식이 계약과 달라 DB에 넣지 않고 따로 쌓은 Kafka 사건 수. 지표로는 없어 Mimir 룰이 못 본다 → **Grafana 관리 알림**이 데이터 DB를 1분마다 조회한다(계정 `grafana_ro`, 최근 5분 토픽별 건수). **왜**: 거부된 사건은 조용히 빠진다(`gpu.fault` · `job.lifecycle` = 장애 지표에서 빠짐, `recovery.state` = HOLD 화면이 「최신 상태 확인 불가」). **한계**: DB나 Grafana가 죽으면 판정하지 않는다(DB는 MON-STD-13 `PostgresDown`이 따로 운다) · 꺼짐은 「5분 동안 새 거부 없음」일 뿐 해결이 아니다 · 이미 거부된 사건은 DB에 없는 채로 남는다 | 0건 (2026-12-10 조회) | 토픽별 최근 5분 1건 이상 (룰 `CollectorEventRejects`, `for` 없음. 토픽마다 알림 1건) | | 1건 기준은 가정이다. 실제 거부로 울린 기록은 아직 없다 | 운영 경험 (김현수, GPU-407) | 데이터 담당 확인 (Slack, 해결 알림 없음 · 거부가 이어지면 30분마다 다시). 볼 것은 `deploy/README.md` 「알람이 울리면」 | 후보 |
| MON-STD-39 | 학습 Job (train이 아닌 단계가 오래 감) | 그 작업 · 세대의 어느 랭크든 `train_stage`가 `eval` · `export` · `busy`인 상태가 이어진 시간(단계는 학습 코드가 알린다, Data v1.28.0). **왜 따로 보나**: 이 단계들은 step이 안 오르는 게 정상이라 MON-STD-37이 보지 않는다 → 그 단계에서 진짜로 멈추면 자동 복구가 없다. **한계**: 단계가 바뀌면 다시 센다 · 평가 · 내보내기가 원래 긴 학습에서는 잘못 걸린다 | 기록 없음 (지금 학습은 이 단계를 쓰지 않는다) | 30분 (룰 `TrainingStageLong`) | | 30분은 가정이다. 실제 평가 · 내보내기 시간이 쌓이면 다시 정한다 | 운영 경험 (2026-12-11 시험에서 단계 구분의 필요를 확인, 30분은 사용자 결정). 실제로 울린 기록은 아직 없다 | 사람 확인 (Slack). 볼 것은 `deploy/README.md` 「알람이 울리면」 | 후보 |

| 번호 | 대상 | 지표 (SLI) | 목표 | 가설 (미확정) | 근거 출처 | 조치 | 상태 |
|---|---|---|---|---|---|---|---|
| SLO-3 | 플랫폼 | 알람 정확도 (주입 장애 vs 분류 결과 혼동 행렬) | | 95% | 실험 (6주 혼동 행렬) | 분류기 룰 수정 | 후보 |

## 5. 룰 · 런북 · 대시보드 추적표 (빈 뼈대)

6단계 검증용. 표준의 모든 행이 룰 · 런북 · 패널과 1:1인지 여기서 확인한다. 빠진 행은 "측정 못 함"으로 솔직히 적는다.

| 번호 | 룰 이름 (`alert:` / Loki ruler) | 런북 | 대시보드 패널 | 확인일 |
|---|---|---|---|---|
| MON-STD-06 · 07 | | | 「Kubernetes 노드」 CPU · 메모리 · 루트 디스크 · 네트워크 (지금은 온프레 노드만, EKS GPU 노드는 overlay 연결 뒤) | 2026-11-13 |
| MON-STD-10 | | | 「수집 파이프라인」 타일 전송 실패 · 전송 지연, 그래프 실패 샘플 · 전송 지연(30초 선) · 대기 샘플 | 2026-11-13 |
| MON-STD-15 | `MonitoringAgentAbsent` · `MonitoringKsmAbsent` (`deploy/monitoring-cluster/storage/mimir/rules/self.yml`, 테스트 `tests/self_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「수집 파이프라인」 타일 Agent | 2026-11-25 |
| MON-STD-16 | | | 「수집 파이프라인」 WAL 크기 | 2026-11-13 |
| MON-STD-18 | `FailoverSiteDown` · `FailoverSiteRecovered` (`deploy/monitoring-cluster/storage/mimir/rules/failover.yml`) | `deploy/README.md` 「알람이 울리면」 | 「모니터링 스택」 ping 성공 여부 · 응답 시간 (pfSense · 인터넷) | 2026-12-18 |
| MON-STD-20 | | | 「Kubernetes 워크로드」 마지막 종료 · 학습 Pod | 2026-11-13 |
| MON-STD-22 | `Watchdog` · `MonitoringNodeDiskWarning` · `MonitoringNodeDiskCritical` · `MonitoringTargetDown` (`deploy/monitoring-cluster/storage/mimir/rules/self.yml`) | | 「모니터링 스택」 타일 다운 대상 · Watchdog · 디스크 최대, 그래프 노드 루트 디스크 사용률(80 · 90% 선) | 2026-11-13 |
| MON-STD-13 | `PostgresDown` (`deploy/monitoring-cluster/storage/mimir/rules/infra.yml`, 테스트 `tests/infra_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「PostgreSQL」 전체 | 2026-11-18 |
| MON-STD-23 | `CollectorLagHigh` · `KafkaBrokerDown` (`infra.yml`, 테스트 `tests/infra_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「Kafka 브로커」 전체 · 「수집기 lag」 행(1000 선) | 2026-11-18 |
| MON-STD-24 | | | 「Proxmox 호스트」 전체 (온도는 5분 평균, 80 · 90°C · NVMe 70°C 선) | 2026-11-13 |
| MON-STD-26 | `HostDiskWarning` · `HostDiskCritical` (`infra.yml`, 테스트 `tests/infra_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「Kafka · DB VM」 · 「pfSense」 타일 디스크 최대, 그래프 루트 디스크 사용률(80 · 90% 선) | 2026-11-18 |
| MON-STD-25 | `RecoveryHold` · `RecoveryRejected`(11/29, 실제 거절로는 미검증) (`deploy/monitoring-cluster/storage/mimir/rules/recovery.yml`, 테스트 `tests/recovery_test.yml`) | | 「장애 복구」 타일 HOLD 누적, HOLD 목록(PostgreSQL 뷰 `data.v_recovery_held`) · HOLD 누적 (지표) | 2026-11-20 |
| MON-STD-27 | `ClassifierDown` · `ClassifierLifecycleUnhealthy` · `SiteEvidenceStale` (`deploy/monitoring-cluster/storage/mimir/rules/classifier.yml`, 테스트 `tests/classifier_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「장애 복구」 타일 분류기, 그래프 받은 알람 · 발행한 사건 · 버린 것 · 상태 | 2026-11-20 |
| MON-STD-28 | `RecoveryHeartbeatStale` · `RecoveryHeartbeatReadFailing` (`deploy/monitoring-cluster/storage/mimir/rules/recovery.yml`, 테스트 `tests/recovery_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「장애 복구」 하트비트 경과(60초 선) · 하트비트 조회 | 2026-11-20 |
| MON-STD-29 | `RecoveryControllerDown` · `RecoveryControllerRestarting` · `RecoveryControllerStuck` (`deploy/monitoring-cluster/storage/mimir/rules/recovery.yml`, 테스트 `tests/recovery_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「장애 복구」 타일 컨트롤러 · 소비 지연, 그래프 Ready · 재시작 · 소비 지연 | 2026-11-25 |
| MON-STD-30 | `TrainingStalled` (`deploy/monitoring-cluster/storage/mimir/rules/training.yml`, 테스트 `tests/training_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「학습 작업」 타일 정체 작업(지표가 들어오는 작업만 센다), 그래프 현재 step · 체크포인트 step · 진행 속도 | 2026-11-25 |
| MON-STD-31 | `WorkloadReplicasDegraded` · `WorkloadDown` · `EksWorkloadDown` (`deploy/monitoring-cluster/storage/mimir/rules/workloads.yml`, 테스트 `tests/workloads_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「Kubernetes 워크로드」 타일 복제 부족, 표 워크로드 복제 (cluster · namespace 선택) | 2026-11-25 |
| MON-STD-32 | `LogShippingDropping` · `LogShippingStopped` · `LokiIngestStopped` (`deploy/monitoring-cluster/storage/mimir/rules/self.yml`, 테스트 `tests/self_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「수집 파이프라인」 타일 버린 로그, 그래프 출력 오류 · 버림 · 처리한 로그 · Loki로 보낸 로그 | 2026-11-25 |
| MON-STD-33 | `EksGpuNodesShort` (`deploy/monitoring-cluster/storage/mimir/rules/workloads.yml`, 테스트 `tests/workloads_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「Kubernetes 노드」 그 EKS의 노드 목록 | 2026-12-01 |
| MON-STD-34 | `EksGpuNodeQuarantinedLong` (`deploy/monitoring-cluster/storage/mimir/rules/workloads.yml`, 테스트 `tests/workloads_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「Kubernetes 노드」 그 EKS의 노드 목록 | 2026-12-02 |
| MON-STD-35 | `TrainingSlow` (`deploy/monitoring-cluster/storage/mimir/rules/training.yml`, 테스트 `tests/training_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「학습 작업」 그래프 현재 step · 진행 속도 | 2026-12-03 |
| MON-STD-36 | `TrainingNetworkSuspect` · 기록 `training:silent_stall` (`deploy/monitoring-cluster/storage/mimir/rules/training.yml`, 테스트 `tests/training_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「학습 작업」 그래프 현재 step · 「GPU」 사용률 · 「Kubernetes 노드」 네트워크 송신 | 2026-12-08 |
| MON-STD-37 | `FailoverTrainingStalled` (`deploy/monitoring-cluster/storage/mimir/rules/failover.yml`, 테스트 `tests/failover_test.yml`) | 사람 대응 없음(분류기가 받는다). 켜고 확인하는 절차는 `deploy/README.md` 「장애 주입」 ⑩ | 「학습 작업」 그래프 현재 step | 2026-12-08 |
| MON-STD-38 | `CollectorEventRejects` (Mimir 룰이 아니라 Grafana 관리 알림: `deploy/monitoring-cluster/values/grafana.yaml`의 `alerting:`, 라우트는 `values/alertmanager.yaml`. promtool 테스트 없음) | `deploy/README.md` 「알람이 울리면」 | 없음 (Grafana Alerting 화면의 규칙 상태) | 2026-12-10 |
| MON-STD-39 | `TrainingStageLong` (`deploy/monitoring-cluster/storage/mimir/rules/training.yml`, 테스트 `tests/training_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 「학습 작업」 단계 패널 | 2026-12-14 |
| MON-STD-40 | `ServiceHttp5xx` (`infra.yml`, 테스트 `tests/infra_test.yml`) | `deploy/README.md` 「알람이 울리면」 | 없음 | 2026-12-17 |
| MON-STD-01 | | | 「GPU」 타일 온도 여유, 그래프 GPU 온도(한계 3단 점선) | 2026-11-20 |
| MON-STD-02 | | | 「GPU」 타일 감속 GPU, 그래프 감속 사유 · 감속 시간 비율 · SM 클럭 | 2026-11-20 |
| MON-STD-03 | | | 「GPU」 타일 ECC DBE · 폐기 대기, 그래프 ECC SBE 증가 · 페이지 폐기 | 2026-11-20 |
| MON-STD-04 | `FailoverXidKernel` (`deploy/monitoring-cluster/storage/loki/rules/xid.yml`, 2026-11-27 GPU-218 — 2026-11-30 실제 Xid 43 줄로 확인: 줄 → 발화 11초, 사건 발행 7.6 ~ 11.2초) · 보조 `FailoverXidDcgm` (`deploy/monitoring-cluster/storage/mimir/rules/failover.yml`) | | 「GPU」 타일 Xid GPU, 그래프 Xid · 커널 Xid 로그 (11/30 시험 Xid 43 두 건이 보임) | 2026-11-20 |
| MON-STD-05 | | | 「GPU」 GPU 사용률 · GPU 메모리 | 2026-11-20 |
| MON-STD-08 | | | 「학습 작업」 타일 스트래글러 · 데이터 대기, 그래프 스트래글러 비율(1.5 · 2.0 선) · 랭크 계산 · 통신 · 데이터 대기(0.1초 선) | 2026-11-20 |
| 나머지 09 · 11 · 12 · 14 · 17 · 19 · 21 | | | | |
| SLO-1 ~ 4 | | | | |

## 6. 채우는 순서와 변경 규칙

| 단계 (로드맵) | 채워지는 열 |
|---|---|
| 2 규약 (2~3주) | 조치 열의 런북 이름, 룰 annotation `standard: MON-STD-nn`, 추적표의 룰 이름 |
| 3 기준선 (4~6주 누적) | 정상 열 (근거 = 기준선). 4주에 첫 분포, 6주에 누적분으로 재계산 |
| 4 임계값 (5주) | 경고 · 위험 열 (근거 = 실험). 확정되면 가설 열 비우고 상태 → 확정 |
| 5 SLO (5~6주) | SLO 행 목표 |
| 6 검증 (6주) | 추적표 전 행, 상태 `측정 못 함` 정리 |

- 번호는 재사용 · 재배열하지 않는다. 행 추가는 다음 번호(현재 41).
- 본표에는 실측 · 벤더 · 팀 결정 근거가 있는 항목만 둔다. 새 항목은 4.10 후보로 시작하고, 값을 잰 뒤 본표로 올린다.
- 값을 바꾸면 근거 링크를 같이 바꾼다. 근거 없는 변경은 가설 열로만.
- 룰 annotation `standard` 값이 이 표에 없으면 CI에서 실패시킨다 (2단계에서 promtool 테스트에 추가).
