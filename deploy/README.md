# 모니터링 스택 (k8s) — 런북

모니터링 클러스터(monitoring1~3, `docs/monitoring-cluster.md`)에 올리는 스택. 옛 VM 1대 docker compose 구성을 대체했다(`compose/`는 v1.51.0까지 레포에 있었다). 이 문서가 MON-STD-22 "모니터링 클러스터 복구 런북"이다. 부 담당이 이 절차만으로 다시 올릴 수 있어야 한다.

상태(11/24): ADR-18 목표 구성 — 저장소 **×3**(Mimir · Loki RF 3, Tempo 분산형), Alertmanager · Agent · 분류기 **×2**, Grafana ×1(계획 · 결과 `docs/monitoring-ha.md`, GPU-227). 블록 · 청크는 **S3**(11/16 전환, 버킷 `devoops-prod-monitoring-947027666399-us-east-2`의 `mimir/` · `loki/` · `tempo/`), 배포는 **ArgoCD**(11/17, 아래 「적용」). 클러스터에 붙이는 수집 층은 `cluster-common/` · `manager-cluster/` · `eks/`(아래 절).

## 구성

| 구성물 | 방법 | 개수 | PVC | 배치 (11/24) | 클러스터 안 주소 | 밖 주소 (서비스 VIP) |
|---|---|---|---|---|---|---|
| StorageClass `local-path` | Helm `containeroo/local-path-provisioner` | 1 | - | - | - | - |
| Mimir 3.2.4 (지표 저장 · 룰 평가) | `monitoring-cluster/storage/mimir/` | 3 (RF 3) | 10Gi × 3 | 노드마다 하나 | `mimir.monitoring.svc:9009` | `172.30.0.35:9009` |
| Prometheus Agent v3.15.1 (스크레이프 → Mimir) | `monitoring-cluster/storage/prometheus-agent/` | 2 (HA tracker) | 2Gi (WAL) × 2 | 서로 다른 노드 | `prometheus-agent:9090` | - |
| Loki 3.7.9 | Helm `grafana-community/loki` | 3 (RF 3) | 10Gi × 3 | 노드마다 하나 | `loki.monitoring.svc:3100` | `172.30.0.35:3100` |
| Tempo 3.1.1 분산형 | Helm `grafana-community/tempo-distributed` | 구성 요소 7종 · 17 Pod + rollout-operator 1 (아래) | 없음 | 흩어짐 | `tempo-query-frontend.monitoring.svc:3200`(조회) | `172.30.0.35:4317` · `:4318` (OTLP만) |
| Alertmanager v0.34.2 | Helm `prometheus-community/alertmanager` | 2 (클러스터링) | 1Gi × 2 | 서로 다른 노드 | `alertmanager.monitoring.svc:9093` | `172.30.0.35:9093` |
| Grafana 13.3.0 | Helm `grafana-community/grafana` | 1 | 2Gi | 한 노드 | `grafana.monitoring.svc:3000` | `http://172.30.0.35:3000` |
| node-exporter 1.12.1 | Helm | 노드마다 | - | 3대 | - | - |
| kube-state-metrics v2.20.0 (11/13 추가) | Helm `prometheus-community/kube-state-metrics` | 1 | - | - | `kube-state-metrics:8080` | - |
| blackbox_exporter v0.29.1 | Helm | 1 | - | monitoring2 | `blackbox-exporter:9115` | - |
| kafka_exporter v1.11.0 (11/17 추가) | Helm `prometheus-community/prometheus-kafka-exporter` | 1 | - | - | `kafka-exporter:9308` | - |
| postgres_exporter v0.20.1 (11/17 추가) | Helm `prometheus-community/prometheus-postgres-exporter` | 1 | - | - | `postgres-exporter:80` | - |

- 버전은 `versions.env` 한 곳에. Grafana · Loki · Tempo 차트는 2026-01부터 `grafana-community/helm-charts`(옛 `grafana/*`는 deprecated)
- Tempo 분산형: distributor · query-frontend · querier 각 2, block-builder 3 · live-store 3 × 존 2(= Kafka `tempo.ingest` 파티션 3), backend-scheduler · backend-worker 각 1, rollout-operator 1. 쓰기는 Kafka를 거친다(`docs/monitoring-ha.md` 3.6)
- PVC는 local-path라 **만들어진 노드에 묶인다.** 노드 하나가 죽으면 남은 복제본으로 버티고, 노드를 새로 만들 때만 옛 PVC를 지워야 한다(`docs/monitoring-ha.md` 6절). Tempo 분산형은 PVC가 없어 묶이지 않는다. cAdvisor는 따로 안 깔고 kubelet 내장 것을 긁는다
- Mimir · Loki의 PVC에는 WAL · 아직 안 올린 최근 데이터 · 캐시만 있다(Tempo는 같은 역할을 Kafka가 한다). 오래 두는 데이터는 S3에 있고 보존 30일은 각 앱 설정이 지킨다(버킷에는 수명 규칙 없음). S3 키는 Pod 안 `aws-credentials` 사이드카가 인증서(IAM Roles Anywhere)로 1시간짜리를 받아 준다
- 밖으로 나가는 문은 전부 `type: LoadBalancer` + `kube-vip.io/loadbalancerIPs: "172.30.0.35"`, 포트로 공유. Loki · Tempo는 차트 Service를 내부용으로 두고 `monitoring-cluster/storage/external/services.yaml`이 필요한 포트만 연다

수집 대상(Agent `monitoring-cluster/storage/prometheus-agent/prometheus.yml`): kubelet 3 · cAdvisor 3 · node-exporter 3 · kube-state-metrics 1 · 스택 자신 · blackbox probe(pfSense 172.30.0.1 · 인터넷 1.1.1.1) · **Proxmox 호스트 5대(`job="pve-host"`)** · Kafka JMX(`job="kafka-jmx"`) · Kafka · DB VM 4대(`job="vm-host"`) · kafka_exporter · postgres_exporter(아래 「Kafka · DB VM 수집」) · pfSense 2대(`job="pfsense-host"`, 아래 「pfSense 수집」) · 분류기(`job="classifier"`, Pod를 찾아 긁는다).
룰: `monitoring-cluster/storage/mimir/rules/self.yml` 알람 11개(Watchdog · MonitoringNodeDiskWarning/Critical · MonitoringTargetDown · MonitoringReplicasDegraded/AllDown · MonitoringAgentAbsent · MonitoringKsmAbsent(MON-STD-15) · LogShippingDropping · LogShippingStopped · LokiIngestStopped(MON-STD-32)), Mimir ruler가 15초마다 평가.
`monitoring-cluster/storage/mimir/rules/recovery.yml` 7개(MON-STD-25 · 28 · 29): `RecoveryHold` = 복구 컨트롤러의 `recovery_hold_total`이 늘거나 새로 생기면 약 5분 발화 · `RecoveryRejected` = 같은 방식으로 `recovery_rejected_total`(자동 복구 거절) · `RecoveryHeartbeatStale` · `RecoveryHeartbeatReadFailing` = 펜싱 하트비트 멈춤 · 조회 실패 · `RecoveryControllerDown` · `RecoveryControllerRestarting` · `RecoveryControllerStuck` = 복구 컨트롤러 자체가 없음 · 재시작 반복 · `gpu.fault`를 못 읽음(울렸을 때 볼 것은 아래 「알람이 울리면」). 단위 테스트는 `monitoring-cluster/storage/mimir/tests/recovery_test.yml`(lint 단계가 돌림, 클러스터에는 안 실림).
`monitoring-cluster/storage/mimir/rules/records.yml` 레코딩 룰 7개: 대시보드용(OOM kill · OTel 거절 · dcgm 감속 시간 · ECC SBE · PCIe 재시도). `_total` 없는 카운터의 `increase()` · `rate()`를 미리 계산해 Grafana 안내 아이콘이 타일 제목을 가리지 않게 한다.
`monitoring-cluster/storage/mimir/rules/infra.yml` 5개(MON-STD-13 · 23 · 26): PostgreSQL 접속 · 수집기 lag · Kafka 브로커 다운 · Kafka/DB VM과 pfSense의 루트 디스크. 단위 테스트는 `monitoring-cluster/storage/mimir/tests/infra_test.yml`. 울렸을 때 볼 것은 아래 「알람이 울리면」.
`monitoring-cluster/storage/mimir/rules/classifier.yml` 2개(MON-STD-27): 분류기가 없거나 안 긁힘 · `job.lifecycle`을 못 읽음. 단위 테스트는 `monitoring-cluster/storage/mimir/tests/classifier_test.yml`. 울렸을 때 볼 것은 아래 「알람이 울리면」.
`monitoring-cluster/storage/mimir/rules/training.yml` 3개: `TrainingStalled`(MON-STD-30) = trainer는 떠 있는데 step이 5분째 안 늘거나 지표가 없음(12/08 GPU-284, 그 전 10분) · `TrainingSlow`(MON-STD-35) = 최근 10분 진행 속도가 그 작업 · 세대 최고 속도의 1/10 미만 · `TrainingNetworkSuspect`(MON-STD-36) = step이 멈췄는데 GPU는 돌고 노드 송신이 거의 없는 상태가 약 3분. 단위 테스트는 `monitoring-cluster/storage/mimir/tests/training_test.yml`. 울렸을 때 볼 것은 아래 「알람이 울리면」.
`monitoring-cluster/storage/mimir/rules/workloads.yml` 5개(MON-STD-31 · 33 · 34): `WorkloadReplicasDegraded` · `WorkloadDown` = 관리 · 모니터링 클러스터 워크로드의 Ready 수가 원하는 수보다 적음 · 0개, `EksWorkloadDown` = EKS 워크로드 0개(펜싱된 EKS 제외). `EksGpuNodesShort`(MON-STD-33) = EKS의 GPU 노드가 10분째 5대 미만(펜싱된 EKS 제외). `EksGpuNodeQuarantinedLong`(MON-STD-34) = EKS 노드가 격리(`devoops/faulty`)된 채 10분째(펜싱된 EKS 제외, 노드 주석 `devoops/faulty-reason`이 있으면 문구에 원인). 지표를 안 긁는 워크로드(dispatcher · relocator · collector 등)가 죽어도 울린다. 단위 테스트는 `monitoring-cluster/storage/mimir/tests/workloads_test.yml`. 울렸을 때 볼 것은 아래 「알람이 울리면」.

`monitoring-cluster/storage/mimir/rules/failover.yml`: 분류기가 읽는 원인 알람(`FailoverXidDcgm` · `FailoverPodExit` · `FailoverSiteDown` · `FailoverGpuNodeLost` · `FailoverJobFailed` · `FailoverStraggler` · `FailoverSpotNotice` · `FailoverTrainingStalled`). `FailoverTrainingStalled`(12/08, GPU-284, MON-STD-37)는 trainer는 살아 있는데 step이 90초째 안 오를 때 울린다. 라우트는 열려 있고 분류기 `ENABLED_SIGNALS`에 `stall`이 없어 아직 사건으로 나가지 않는다(분류기가 받아서 버린다, `docs/classifier.md` 3.4절). `FailoverSpotNotice`(11/27, GPU-219)는 GPU 노드의 `spot-notice-exporter`가 스팟 회수 예고(2분 전)를 본 동안 울린다. 라우트와 `ENABLED_SIGNALS`에 `spot`이 아직 없어 Alertmanager 화면에만 보인다(켜는 것은 「장애 주입」 ⑨). `FailoverStraggler`(11/26, GPU-296)는 한 랭크가 10분째 느릴 때 울리고 느린 동안 계속 떠 있다. 11/26부터 분류기로 간다(아래 「분류기」). `FailoverJobFailed`(11/25, GPU-220)는 관리 클러스터 JobSet이 실패로 끝난 것을 본다: 죽은 Pod가 MultiKueue 정리로 약 14초 만에 지워져 `FailoverPodExit`이 못 보는 경우를 잡는다. 라우트와 분류기 `ENABLED_SIGNALS`에 `job_failed`가 들어가 11/25부터 사건으로 나간다(작업 · 세대마다 `restart_in_place` 1건). Slack으로 가지 않고 Alertmanager의 `pipeline=failover` 라우트로 간다: Xid · Pod 종료 · GPU 노드 소실 · 사이트는 분류기 웹훅(수신자 `classifier`, 사이트는 11/25부터). 펜싱 안 된 EKS가 사라지면 실제 대피가 나가므로 EKS를 끌 때는 fence부터. 떴는지는 Alertmanager 화면(`http://172.30.0.35:9093`)에서 본다. 라벨 계약과 한계는 `docs/classifier.md` 2절 · 8절, 단위 테스트는 `monitoring-cluster/storage/mimir/tests/failover_test.yml`.
`monitoring-cluster/storage/loki/rules/xid.yml` 1개(MON-STD-04, 11/27 GPU-218): `FailoverXidKernel` = EKS 커널 로그의 `NVRM: Xid` 줄마다 원인 알람(`signal=xid` · `source=dmesg`). Loki ruler가 평가하고 같은 Alertmanager · 분류기 라우트로 간다. 같은 Xid의 `FailoverXidDcgm`과는 분류기가 한 사건으로 묶는다. promtool 대상이 아니라 `scripts/loki-rules-e2e.sh`(로컬 Loki + 합성 줄)로 검사한다. 실제 드라이버 줄로는 아직 확인 전(「장애 주입」 ⑧).
`monitoring-cluster/values/grafana.yaml`의 `alerting:` 1개(MON-STD-38, 12/10 GPU-407): `CollectorEventRejects` = 수집기가 거부한 사건(`data.event_rejects`)이 최근 5분에 토픽별 1건 이상. 값이 데이터 DB 안에만 있어 Mimir 룰이 아니라 **Grafana 관리 알림**으로 둔다(Grafana가 1분마다 DB를 조회 → Alertmanager 데이터소스의 `handleGrafanaManagedAlerts`로 같은 Alertmanager에 보낸다). Grafana 관리 알림은 이런 「DB 안의 값」에만 쓴다. 차트가 `alerting:` 값을 Helm으로 먼저 풀므로 알림 문구의 Grafana 템플릿은 ``{{ `{{ $labels.topic }}` }}``처럼 감싸고, 고친 뒤에는 `helm template`으로 렌더링을 확인한다(CI는 이 렌더링을 보지 않는다). promtool 테스트는 없다.

라우팅: Watchdog → healthchecks.io · `RecoveryHold` · `RecoveryRejected` · `CollectorEventRejects` → Slack `slack-event`(해결 알림 없음: 꺼짐이 해결이 아니라서, 제목 「자동 복구 보류」 · 「자동 복구 거절」 · 「수집기 사건 거부」. `CollectorEventRejects`는 토픽별로 묶고 거부가 이어지면 30분마다 다시 보낸다) · 나머지 → Slack `slack`. `slack-event`는 같은 알람을 설명 봇 `hold-explainer`(웹훅)에도 보낸다(GPU-432, 아래 「알람이 울리면」 `RecoveryHold`).
`recovery.yml`과 `slack-event`는 11/11 19:36 클러스터에 적용했다. 복구 컨트롤러 Pod의 수집 어노테이션은 11/19에 들어갔다(Gitops `onprem/controllers/recovery-controller`, 그 전까지는 `recovery_hold_total`이 수집되지 않아 울릴 수 없었다). 확인: `up{cluster="onprem-manager", namespace="platform"}` 3. HOLD가 한 번도 없으면 `recovery_hold_total` 시계열 자체가 없다.

## 적용

**평소: ArgoCD.** 이 레포 `main`에 머지하면 관리 클러스터의 ArgoCD가 모니터링 클러스터에 반영한다(11/17부터). 손으로 돌릴 명령이 없다.

- Application 11개는 Gitops 레포 `bootstrap/onprem/applications/gpu-monitoring-*.yaml`(프로젝트 `gpu-monitoring`, 대상 클러스터 `monitoring`). **새 Application은 같은 폴더 `kustomization.yaml`의 resources에도 넣는다**(파일만 두면 gpu-root가 만들지 않는다, 11/17 kafka-exporter에서 겪음)
  - `gpu-monitoring-base`: 이 레포 `deploy/monitoring-cluster/storage`(kustomize: Mimir · Prometheus Agent · 밖으로 여는 Service · 룰 · 대시보드)
  - 나머지 10개(`local-path` · `node-exporter` · `kube-state-metrics` · `loki` · `tempo` · `blackbox` · `alertmanager` · `grafana` · `kafka-exporter` · `postgres-exporter`): 차트 버전은 Gitops Application의 `targetRevision`, 값은 이 레포 `deploy/monitoring-cluster/values/*.yaml`
- 자동 sync이고 `prune` · `selfHeal`은 끈다. 저장소 리소스를 자동으로 지우지 않고, 아래 비상 경로로 넣은 변경을 ArgoCD가 되돌리지 않는다(Git이 바뀔 때만 반영)
- prune을 꺼서 **이름이 바뀐 옛 리소스는 남는다.** `mimir.yaml` · `prometheus.yml`을 고치면 ConfigMap 이름(해시)이 바뀌고 옛 ConfigMap이 남아 Application이 OutOfSync로 보일 수 있다. 확인한 뒤 옛 것을 손으로 지운다
- Secret은 ArgoCD가 다루지 않는다. 지금처럼 `scripts/create-secrets.sh`
- 상태 보기: `kubectl -n argocd get applications | grep gpu-monitoring`(관리 클러스터 kubeconfig)

**비상 · 처음 설치: `scripts/deploy-k8s.sh`.** 관리 클러스터가 죽어 ArgoCD를 못 쓰거나 클러스터를 새로 만들었을 때. 처음 · 변경 · 재설치 모두 같은 명령이다.

```bash
# 1회: 차트 레포
helm repo add grafana-community https://grafana-community.github.io/helm-charts/
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add containeroo https://charts.containeroo.ch

export KUBECONFIG=~/gpu-failover/iac/ansible/inventory/monitoring/artifacts/admin.conf
scripts/create-secrets.sh        # 1회(값이 바뀌면 다시). 사람이 터미널에서, 입력은 화면에 안 보임
scripts/deploy-k8s.sh            # 검사(lint) → 적용. API 서버가 172.30.0.30이 아니면 거부한다
```

- `scripts/deploy-k8s.sh --lint-only`: promtool(룰 검사 · 룰 단위 테스트 · Agent 설정) · kustomize 렌더 · helm template · amtool만
- `scripts/deploy-k8s.sh --kind`: 로컬 kind에 더미 Secret으로 올려 구조 확인(`kind create cluster` 뒤). kind에서는 LoadBalancer IP가 안 나오고, ICMP · 이미지 아키텍처가 실 노드와 달라 **kind 통과가 실 클러스터 통과를 뜻하지 않는다**
- `CHART_CACHE=<폴더>`: `<차트>-<버전>.tgz`를 미리 받아 두고 쓰기(GitHub 릴리스 다운로드가 자주 504)
- Mimir · Loki · Tempo는 S3 인증서 Secret(`mimir-s3-cert` · `loki-s3-cert` · `tempo-s3-cert`)이 있어야 뜬다(없으면 스크립트가 적용 전에 멈춘다, kind도 진짜 인증서 필요). Agent · node-exporter · blackbox는 Secret 없이 뜨고, Alertmanager · Grafana는 자기 Secret을 기다린다

시크릿(레포에 없음): `alertmanager-secrets`(`slack_webhook_url` · `healthchecks_ping_url`), `grafana-secrets`(`admin-user` · `admin-password` · `pg-ro-password`). 값 출처는 Slack 앱 `Alertmanager` / healthchecks.io 체크 `alertmanager-watchdog`(period 1분 · grace 4분) / 현수(grafana_ro). postgres_exporter 비밀번호는 `scripts/create-secrets.sh postgres-exporter`로 따로: `postgres-exporter-secrets`(`password`, 현수). S3용 인증서는 `scripts/create-secrets.sh s3-certs <폴더>`로 따로: `mimir-s3-cert` · `loki-s3-cert` · `tempo-s3-cert`(`client.pem` · `client.key`, 기현이 준 ZIP, 만료 2027-01-15).

## 확인

```bash
kubectl -n monitoring get pods,pvc,svc
V=172.30.0.35
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=count by (job) (up == 1)'   # pve-host 5 · kubelet 3 · …
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=up == 0'                    # 다운 대상
curl -s  "http://$V:9009/prometheus/api/v1/rules"                                                     # 알람 룰 14개 + 레코딩 룰 3개, Watchdog firing이 정상
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=probe_success'              # 2개 다 1
kubectl -n monitoring port-forward svc/prometheus-agent 9090   # Agent 대상 상태 화면
```
Alertmanager가 뜨면: healthchecks.io 체크가 Up, `http://172.30.0.35:9093`에 Watchdog. Grafana `http://172.30.0.35:3000` 로그인 후 데이터소스 Mimir · Loki · Tempo.

## 알람이 울리면 (`infra.yml` 11/18 · `classifier.yml` 11/19 · `recovery.yml` 하트비트 11/20 · 컨트롤러 11/25 · 거절 11/29 · `training.yml` 11/25 · `workloads.yml` · 수집 · 로그 11/25)

| 알람 | 뜻 | 먼저 볼 것 |
|---|---|---|
| `PostgresDown` (critical) | postgres_exporter가 DB(172.30.0.50)에 2분째 접속하지 못한다. 수집기가 이벤트를 DB에 못 쓰고 Grafana의 DB 패널이 빈다 | 「Kafka · DB VM」에서 db VM이 살아 있는지 → 살아 있으면 PostgreSQL 프로세스 · 접속 수(「PostgreSQL」 연결 사용) → 데이터 담당(김현수). exporter 자체가 죽은 것이면 이 알람이 아니라 `MonitoringTargetDown`이 온다 |
| `CollectorLagHigh` (warning) | 수집기(`data-collector`)가 안 읽은 메시지가 토픽 하나에 1000건 넘게 10분째 쌓여 있다. DB 반영이 늦는다. 1000은 임시값 | 「Kafka 브로커」 수집기 lag 행: 소비 속도가 0이면 수집기가 멈춘 것(관리 클러스터 `data-system/collector` Pod · 로그), 0이 아니면 유입이 몰린 것 → 데이터 담당 |
| `CollectorEventRejects` (warning) | 수집기가 형식이 계약과 다른 사건을 DB에 넣지 않고 `data.event_rejects`에 쌓았다(최근 5분, 토픽마다 알림 1건). 그 사건은 DB에 없다: `gpu.fault` · `job.lifecycle`이면 장애 지표에서 빠지고 `recovery.state`면 HOLD 화면이 「최신 상태 확인 불가」가 된다. Mimir 룰이 아니라 Grafana 관리 알림이다. 꺼짐은 「5분 동안 새 거부 없음」일 뿐이라 해결 알림이 없고, 거부가 이어지면 30분마다 다시 온다 | 알림 문구의 토픽 → 그 토픽에 쓰는 쪽이 최근에 필드 형식을 바꿨는지(배포 시각과 첫 거부 시각을 견준다) → 거부 이유는 알림 `description`의 SQL(토픽 · 이유별 건수 · 마지막 거부 시각. `description`은 Slack이 아니라 Alertmanager · Grafana Alerting 화면에 보인다) → 데이터 담당(김현수). 고쳐졌는지는 Slack으로 알 수 없다: 고친 버전 배포 뒤 새 거부가 없고 그 토픽의 새 사건이 DB에 들어왔는지로 본다. 이미 거부된 사건은 DB에 없는 채로 남는다 |
| `KafkaBrokerDown` (critical) | Kafka 브로커 하나(JMX `:7071`)가 1분째 응답하지 않는다. 브로커 3대 · 3벌 복제라 한 대로는 흐름이 끊기지 않지만 한 대 더 죽으면 `gpu.fault` · `job.lifecycle`이 멈춘다. 5분 뒤 `MonitoringTargetDown`도 같은 대상에 온다 | 「Kafka · DB VM」에서 그 VM이 살아 있는지(VM이 죽었으면 「Proxmox 호스트」) → 살아 있으면 「Kafka 브로커」의 활성 브로커 · 복제 부족 파티션 → 브로커 프로세스 재시작은 데이터 담당(김현수) |
| `HostDiskWarning` · `HostDiskCritical` | Kafka 3대 · DB VM · pfSense 2대 중 하나의 루트 디스크가 80% · 90%를 5분째 넘었다 | 「Kafka · DB VM」 · 「pfSense」 루트 디스크 그래프로 어느 호스트인지 · 언제부터 늘었는지 → Kafka는 로그 보존, DB는 테이블 크기(「PostgreSQL」) → Kafka · DB VM은 데이터 담당, pfSense는 인프라 담당(박기현) |
| `ServiceHttp5xx` (warning) | 웹 서비스(Traefik 뒤 `platform-*`)가 5xx를 10분에 5건 이상, 20분째 내고 있다. Pod는 떠 있는데 특정 화면 · API만 실패하는 경우다(12/16: Backend 권한이 빠져 작업 목록이 19시간 502). 요청이 있어야 보이므로 조용하다고 정상은 아니다 | 어느 경로인지: Loki `{k8s_cluster_name="onprem-manager", service_name="backend"}`에서 오류 줄 → 최근 배포(Gitops `deploy(backend)` · `deploy(frontend)` 커밋)와 시각 대조 → 서비스 담당(노찬경). 권한 오류(`AccessDenied`)면 IaC 적용 여부를 인프라 담당(박기현)에게 |
| `MonitoringTargetDown` (warning) | 스크레이프 대상 하나가 5분째 응답하지 않는다(`up == 0`). EKS의 Ready가 아닌 노드에 붙은 대상은 뺀다(12/01, GPU-284: 스팟으로 회수된 노드는 노드 객체가 지워질 때까지 7 ~ 9분 남아 회수 한 번마다 울렸다. 노드가 죽은 것은 `FailoverGpuNodeLost` · `EksGpuNodesShort`가 본다). 문구에 무엇인지 나온다(v1.34.0): Pod 대상 「클러스터 · 네임스페이스/Pod (노드)」, 호스트 대상 「job 호스트」(pve · vm · pfSense · Kafka JMX), 그 밖 「클러스터 · job (노드)」. 뒤 괄호는 IP:포트 | Pod 대상이면 「Kubernetes 워크로드」에서 그 클러스터 · 네임스페이스의 「대기 중 컨테이너」(CrashLoopBackOff인지)와 재시작 수 → Loki `{k8s_namespace_name="…", k8s_pod_name="…"}`로 마지막 로그. 켜졌다 꺼졌다 반복하면 재시작 루프다(11/25 복구 컨트롤러: 시험 사건 하나에서 계속 죽음). 호스트 대상이면 그 호스트 대시보드에서 살아 있는지 |
| `ClassifierDown` (critical) | 알람을 처리하는 분류기(대장, `classifier_leader == 1`)가 3분째 없다: Pod가 없거나, `/metrics`가 안 긁히거나, 둘 다 떠 있는데 아무도 Lease를 못 잡았다. 원인 알람이 떠도 `gpu.fault`가 나가지 않아 자동 복구가 시작되지 않는다 | `kubectl -n monitoring get deploy,pod -l app.kubernetes.io/name=classifier` → Pod가 없거나 못 뜨면 `describe pod`(이미지 pull · `ghcr-pull`) · `logs`(`lease.error`가 이어지면 API 서버 접근 · Role `classifier`, 대장이 된 뒤 Kafka에서 기억을 되살리지 못하면 스스로 끝나 재시작을 반복한다 → 브로커 상태는 「Kafka 브로커」) · `kubectl -n monitoring get lease classifier`(지금 대장) · Argo CD `gpu-monitoring-classifier`. Pod가 멀쩡하면 Agent 쪽(`up{job="prometheus-agent", cluster="monitoring"}`) |
| `ClassifierLifecycleUnhealthy` (critical) | 대장 분류기가 `job.lifecycle`을 2분째 못 읽는다(대기 쪽은 원래 읽지 않는다). 그동안 Pod 종료 신호는 전부 `hold`로 나가 사람이 봐야 한다(`RecoveryHold`가 따라 울릴 수 있다) | 알람의 `pod` 라벨이 대장이다. `kubectl -n monitoring logs <그 Pod> \| grep kafka.health_changed`의 `reason` → 브로커 문제면 「Kafka 브로커」에서 복구를 기다린다(돌아오면 알람이 꺼진다). 브로커가 멀쩡한데 안 꺼지면(메시지 반영 실패는 재시작 전까지 0으로 남는다) `kubectl -n monitoring rollout restart deploy/classifier` |
| `SiteEvidenceStale` (warning) | AWS 상태(VPN 터널 · EKS 인스턴스)를 읽는 `site-evidence-exporter`의 조회가 1분 넘게 실패한 상태가 2분 이어졌거나 지표가 없다. 분류기가 사이트 장애의 원인을 못 가려 `hold`로 낸다 → **이 알람이 울리는 동안에는 진짜 EKS 장애도 자동 대피가 시작되지 않는다**(분류기 `SITE_EVIDENCE`가 켜져 있을 때. 꺼져 있으면 조치에 영향 없음) | `kubectl -n monitoring get pod -l app.kubernetes.io/name=site-evidence-exporter` → Pod가 없거나 재시작을 반복하면 `logs`(사이드카가 키를 못 받으면 Secret `site-evidence-cert` · 인증서 만료) → 어느 조회가 실패하는지 `time() - site_evidence_last_success_timestamp_seconds`의 `api` 라벨 → 온프레 인터넷이 끊겼는지(1.1.1.1 프로브). 그동안 사이트 장애가 나면 `RecoveryHold`를 보고 사람이 판단한다 |
| `RecoveryHeartbeatStale` (warning) | 학습 중인 작업의 rank 0 사이드카가 DynamoDB 펜싱 하트비트를 60초 넘게(그 상태 1분) 안 찍었다. 그동안 새 체크포인트가 승인되지 않아, 장애가 나면 옛 승인본부터 다시 한다 | 같은 작업에 Xid · Pod 종료 · 사이트 알람이 같이 왔는지(노드 · 사이트 장애) → 없으면 사이드카: `kube_pod_container_status_restarts_total{container="ckpt-sidecar"}`(liveness probe가 300초 멈춤에 재시작) · Loki `{k8s_container_name="ckpt-sidecar"}` → 데이터 담당(김현수). 자동 복구와는 연결돼 있지 않다(ADR-44) |
| `RecoveryHeartbeatReadFailing` (warning) | 복구 컨트롤러 Pod 전부가 10분째 펜싱 테이블을 못 읽는다. 하트비트가 멈춰도 위 알람이 울리지 않는 상태 | `recovery_fencing_heartbeat_read_errors_total`이 30초마다 느는지 → 온프레 인터넷(「모니터링 스택」 ping · pfSense) → 멀쩡하면 IAM(IaC `recovery-data-access`의 펜싱 테이블 `dynamodb:Scan`) · 인증 사이드카 `aws-auth` 로그 → 컨트롤러 담당(한송이). 실패 이유는 컨트롤러 로그에 남지 않는다(11/20 기준) |
| `RecoveryHold` (critical) | 복구 컨트롤러가 그 작업의 자동 복구를 보류(HOLD)했다. 사람이 원인을 보고 풀어야 이어진다. 약 5분 울리고 꺼지며, 꺼짐은 해결이 아니다(해결 알림 없음) | **알림의 스레드 답글**: 봇 `hold-explainer`(GPU-432)가 사유 코드의 한글 설명과 작업 ID · 사건 ID가 채워진 확인 명령(LogQL · PromQL · `kubectl` · AWS CLI)을 단다. 설명 · 명령의 원본은 `monitoring-cluster/storage/hold-explainer/reasons.py`(컨트롤러에 사유 코드가 생기면 여기에 넣는다. 룰 문구에 있는 코드가 빠지면 CI가 실패). 답글이 없으면 `kubectl -n monitoring logs deploy/hold-explainer`의 `reply.failed`(토큰 = Secret `alertmanager-secrets`의 `slack_bot_token`, 봇이 채널에 초대돼 있는지) → 그동안은 `reasons.py`를 직접 읽는다. 알림을 못 찾으면 답글 대신 일반 메시지로 올라온다. 작업이 도는 EKS는 답글에 없다(알람의 `cluster`가 관리 클러스터라서) → 컨트롤러 기록에서 본다 |
| `RecoveryRejected` (critical) | 복구 컨트롤러가 그 작업의 자동 복구를 거절(REJECTED)로 끝냈다. HOLD와 달리 다시 시도하지 않는다. 약 5분 울리고 꺼지며, 꺼짐은 해결이 아니다(해결 알림 없음) | 알람의 `reason`: `classifier_refuse` = 분류기가 `refuse`를 냈다(메모리 부족 · 학습 코드 오류. 작업 설정이나 `train.py`를 고쳐 다시 내야 한다) → `gpu.fault`의 그 사건 `raw.log_line` · 작업을 낸 사람 · `retry_limit_reached` = 작업당 자동 복구 한도(3회)를 넘었다 → 같은 작업의 앞선 사건들이 같은 원인인지 · `config_mismatch` · `registration_missing` · `other` → 컨트롤러 담당(한송이) |
| `RecoveryControllerDown` (critical) | 복구 컨트롤러(관리 클러스터 `platform/recovery-controller`) Ready가 2분째 0개다. `gpu.fault`가 나가도 자동 복구가 시작되지 않는다 | `kubectl -n platform get pod -l app.kubernetes.io/name=recovery-controller`(관리 클러스터)로 상태 → CrashLoopBackOff면 `logs <Pod> -c controller --previous`의 마지막 오류(11/25는 Gitops `config.json`에 없어진 설정 블록이 남아 시작을 거부했다) → 컨트롤러 담당(한송이). 그동안 난 장애는 사람이 본다 |
| `RecoveryControllerRestarting` (warning) | 컨트롤러 Pod 3개의 재시작이 15분 동안 합쳐 3번 이상이다. 사이사이 Ready로 보여도 같은 사건을 읽을 때마다 죽고 있을 수 있다(11/24 밤 17시간) | `kubectl -n platform logs <Pod> -c controller --previous \| tail`의 오류와 그 직전에 읽은 `event_id` → 아래 `RecoveryControllerStuck`이 같이 울리면 그 사건이 원인이다 → 사건 내용(`gpu.fault`의 그 오프셋)과 함께 컨트롤러 담당. 시험 사건을 보낸 직후라면 그것부터 의심 |
| `RecoveryControllerStuck` (critical) | 컨트롤러가 `gpu.fault`에 안 읽은 사건을 5분째 남겨 두고 있다(평소 0, 사건 하나는 몇 초). 그 사건과 뒤에 오는 사건의 복구가 모두 멈춰 있다 | 「Kubernetes 워크로드」 cluster = onprem-manager · namespace = platform에서 컨트롤러 Pod가 살아 있는지 · 재시작하는지 → 로그에서 같은 `event_id`가 되풀이되는지(11/25 17:00 `node`가 없는 사건에서 19분) → 컨트롤러 담당. 분류기가 새 종류의 사건을 내기 시작한 직후라면 그 신호를 끌지 사용자와 정한다 |
| `TrainingStalled` (warning) | trainer가 Running인 작업 · 세대인데 `train_current_step`이 5분째 한 번도 안 늘었거나 지표가 아예 안 들어온다. 복구 뒤 새 세대라면 「Pod는 떴는데 학습은 안 도는」 상태다(11/25 세대 2) | 「학습 작업」에서 그 job_id · 세대를 골라 현재 step이 보이는지 → **아예 안 보이면** 「Kubernetes 워크로드」(그 EKS · training)에서 trainer 재시작 · 종료 사유와 trainer 로그(랭크끼리 주소를 못 찾아 기다리는지 — 11/25는 재제출본에 옛 세대 Pod 주소가 남았다) → 스케줄링 담당(김성모) / **보이는데 멈췄으면** 단계가 저장(checkpoint)인지 · 「GPU」에서 그 노드 사용률이 0인지 · 같은 작업에 Xid · 하트비트 알람이 같이 왔는지 → 데이터 담당(김현수). 자동 복구는 걸리지 않으므로 다시 돌릴지는 사람이 정한다 |
| `TrainingSlow` (warning) | 그 작업 · 세대의 최근 10분 진행 속도가 지금까지 낸 최고 속도의 1/10 미만으로 2분 이어졌다. 죽지도 멈추지도 않고 아주 느리게 도는 상태다(12/03 통신 지연 주입: step 하나에 11분, 오류 줄 없음). 완전히 멈췄으면 `TrainingStalled`도 같이 온다 | 「학습 작업」에서 그 job_id · 세대의 진행 속도가 언제부터 떨어졌는지 → 랭크 사이 통신부터 의심한다(trainer 로그에 오류 줄이 없어도 된다): 그 시각에 걸어 둔 주입(`net-block` Pod · `tc`)이 있는지 · 「Kubernetes 노드」에서 그 작업 노드의 네트워크 오류 · 재전송 → 한 랭크만 느리면 스트래글러 쪽(`FailoverStraggler`가 울렸는지). 자동 복구는 걸리지 않으므로 중단 · 재제출은 사람이 정한다 |
| `TrainingNetworkSuspect` (warning) | 그 작업 · 세대의 step이 멈췄는데(2분) 작업이 도는 노드들의 GPU 사용률은 전부 90% 이상이고 노드 송신은 전부 1 MB/s 미만인 상태가 1분 더 이어졌다. 랭크들이 서로의 답을 기다리며 멈춘 모양이라 랭크 사이 통신이 조용히 막힌 것을 의심한다. 멈춘 뒤 약 3분에 온다. 그대로 두면 약 10분 40초에 프로세스가 스스로 죽고 재시작된다(같은 노드에서). 통신이 끊겨 바로 죽는 경우는 이 알람이 오지 않는다 | 그 시각에 걸어 둔 주입(`net-block` Pod · `tc`)이 있는지 → 「Kubernetes 노드」에서 그 작업 노드들의 네트워크 송신 · 오류가 언제부터 떨어졌는지 → 한 노드만 그렇다면 그 노드를 의심한다. 자동 복구는 프로세스가 죽은 뒤에야 걸리므로, 기다리지 않으려면 중단 · 재제출은 사람이 정한다. 통신이 아닌데 울렸다면(예: 긴 저장 중) 그 작업 · 시각을 남긴다 — 기준은 가설이다(MON-STD-36) |
| `TrainingStageLong` (warning) | 그 작업 · 세대가 `train`이 아닌 단계(문구에 `eval` · `export` · `busy` 중 하나)에 30분째 머문다. 이 단계들은 step이 안 오르는 게 정상이라 학습 멈춤 자동 복구(`FailoverTrainingStalled`)가 보지 않는다 → 여기서 진짜로 멈췄으면 아무도 다시 띄우지 않는다 | 「학습 작업」에서 그 작업의 단계 패널(언제 그 단계로 들어갔나) · GPU 사용률 · 학습 로그 마지막 줄 → 평가 · 내보내기가 원래 긴 학습이면 그대로 둔다(그 작업 · 걸린 시간을 남긴다 — 30분은 가설이다, MON-STD-39). GPU가 놀고 로그가 멈췄으면 중단 · 재제출은 사람이 정한다 |
| `WorkloadReplicasDegraded` (warning) | 관리 · 모니터링 클러스터의 Deployment · StatefulSet 하나가 10분째 원하는 수보다 적게 Ready다. 문구에 「클러스터 · 네임스페이스/이름」이 나온다. 모니터링 클러스터 `monitoring` 네임스페이스는 `MonitoringReplicasDegraded`가 따로 알린다 | 「Kubernetes 워크로드」에서 그 cluster · namespace → Pod 상태 · 대기 사유 · 재시작(Pending이면 노드 자원 · 노드 다운, CrashLoop이면 `kubectl logs --previous`) → 그 워크로드 담당(platform = 서비스 · 스케줄링 · 복구, data-system = 데이터, 그 밖 = 인프라) |
| `WorkloadDown` (critical) | 관리 · 모니터링 클러스터의 워크로드(DaemonSet 포함) 하나가 2분째 Ready 0개다 = 그 기능이 멈췄다. dispatcher · relocator면 복구 재배치가, collector · job-watcher면 `job.lifecycle` · DB 반영이, jobset-controller · Kueue면 학습 제출이 멈춘다. 복구 컨트롤러 0개는 `RecoveryControllerDown`이 알린다 | 위와 같다. 0개로 줄인 것이 의도라면(원하는 수 0) 울리지 않으므로, 울렸다면 뜨려다 못 뜨는 것이다 → `kubectl -n <namespace> describe deploy/<이름>` · 이벤트 → 담당 |
| `EksWorkloadDown` (critical) | 켜져 있는(펜싱 안 된) EKS의 Deployment · DaemonSet 하나가 5분째 Ready 0개다. dcgm-exporter면 Xid 신호가, kube-state-metrics면 Pod 종료 · 노드 소실 알람이, Kueue · JobSet이면 그 EKS의 학습 시작이 멈춘다 | 「Kubernetes 워크로드」 그 EKS → 어느 노드에서 못 뜨는지. CPU 노드(system, 1대)가 죽으면 Kueue · JobSet · KSM · Agent · OTel 게이트웨이가 같이 0개가 된다 → 「Kubernetes 노드」에서 system 노드 확인 → 인프라 담당(박기현). EKS를 내리는 중이면 먼저 펜싱했는지(펜싱하면 안 울린다) |
| `EksGpuNodesShort` (warning) | 켜져 있는(펜싱 안 된) EKS에서 Ready이고 GPU가 잡힌 노드가 10분째 5대보다 적다. 학습 4대 + 예비 1대 전제가 깨져, 그 EKS에서 학습이 대기하거나 복구 때 옮길 자리가 없다 | `aws autoscaling describe-scaling-activities --auto-scaling-group-name <노드그룹의 ASG>`에서 실패 사유를 본다. `UnfulfillableCapacity` = 스팟 용량 없음 → 인프라 담당(박기현). 노드는 Ready인데 GPU가 안 잡힌 경우(드라이버 · device plugin)도 여기 걸린다 → 「GPU」 대시보드. EKS를 내리는 중이면 먼저 펜싱했는지 |
| `EksGpuNodeQuarantinedLong` (warning) | EKS 노드가 격리(cordon + `devoops/faulty` taint)된 채 10분째다. 격리는 스스로 풀리지 않아 그 EKS의 GPU 한 장이 계속 빠져 있다(학습 대기 · 복구 때 옮길 자리 부족) | 왜 격리됐는지부터: 알림 문구의 「원인」(relocator가 노드 주석 `devoops/faulty-reason`에 남긴 값, GPU-341). 「원인 미기록」이면 관리 클러스터 `kubectl -n training get relocationrequests.scheduling.devoops.site -o wide`에서 그 노드가 든 요청의 `spec.reason`. `straggler`(느림)면 GPU는 멀쩡할 수 있다 → 「GPU」 대시보드에서 그 노드 클럭 · 온도를 보고 `kubectl taint node <노드> devoops/faulty:NoSchedule- && kubectl uncordon <노드>`. `hardware`(Xid 등)면 풀지 않는다 → 인스턴스 교체는 인프라 담당(박기현). 검사 Job이 돌았으면 결과부터 본다(아래 「격리된 GPU 노드 검사 틀」). relocator 2.23.0부터 스트래글러 격리는 검사 뒤 자동 복귀 · 교체한다(GPU-341, 실제 동작은 12/02 기준 확인 전) — 이 알림이 왔으면 그 처리가 10분 안에 끝나지 않은 것이다 |
| `MonitoringAgentAbsent` (critical) | 모니터링 또는 관리 클러스터의 Prometheus Agent 지표가 2분째 하나도 없다 = Agent 2개가 다 죽었거나 Mimir로 못 보낸다. 그 클러스터를 보는 알람(Pod 수 · HOLD · 복구 컨트롤러 · 하트비트)이 전부 꺼져 있다 | `kubectl -n monitoring get sts,pod -l app.kubernetes.io/name=prometheus-agent`(그 클러스터) → Pod가 살아 있으면 Agent 로그의 remote_write 오류(Mimir `172.30.0.35:9009` · 거절 사유) → Mimir 쪽 「모니터링 스택」 유입량. 두 클러스터가 같이 울리면 Mimir · 서비스 VIP 문제다 |
| `MonitoringKsmAbsent` (critical) | Agent는 살아 있는데 그 클러스터의 kube-state-metrics가 5분째 없거나 응답하지 않는다. Pod 수 룰 · `FailoverPodExit` · `FailoverGpuNodeLost` · `FailoverJobFailed`(관리 클러스터) · 하트비트 알람이 그 클러스터에서 꺼져 있다 = **장애가 나도 `gpu.fault`가 안 나갈 수 있다** | `kubectl -n monitoring get deploy,pod -l app.kubernetes.io/name=kube-state-metrics`(그 클러스터) → Pending이면 노드, CrashLoop이면 로그(CustomResourceState 설정 오류는 시작을 막는다). EKS면 system 노드 확인 |
| `LogShippingDropping` (warning) | 그 클러스터의 Fluent Bit이 최근 10분에 로그를 버렸거나 재시도를 포기했다. 평소 0이다. 그 구간 로그는 Loki에 없다 | 「수집 파이프라인」 출력 오류 · 버림 그래프 → 받는 쪽: 모니터링 클러스터는 Loki 직접, 관리 클러스터 · EKS는 OTel 게이트웨이(큐 · 거절) → Loki(`172.30.0.35:3100`) 수신 한도 · 디스크. EKS면 VPN |
| `LogShippingStopped` (warning) | Fluent Bit은 떠 있는데 그 클러스터에서 약 20분째 로그가 한 줄도 안 나갔다(평소 초당 수 줄 이상). 펜싱된 EKS는 제외 | Fluent Bit Pod 로그의 입력 오류(tail DB · journald 경로) · 출력 연결 오류 → `kubectl -n monitoring rollout restart ds/fluent-bit`(그 클러스터)는 원인을 본 뒤에 |
| `LokiIngestStopped` (critical) | Loki에 약 20분째 어떤 클러스터의 로그도 안 들어왔다 | Loki Pod 3개 상태(`MonitoringReplicas*`가 같이 울렸는지) → 서비스 VIP `172.30.0.35:3100` 응답(`curl …/ready`) → Loki 로그의 수신 거절(한도 · 디스크 · S3). 지표는 멀쩡한데 로그만 끊긴 것이면 Loki 쪽이다 |

**알람이 덮지 못하는 것(알고 두는 한계)**

- `FailoverSiteDown`은 「그 EKS의 Agent 지표가 2분 끊김」을 본다. EKS의 Agent · KSM은 CPU 노드(system, 1대)에 떠서, **GPU 노드는 멀쩡한데 CPU 노드만 죽어도 사이트 장애로 분류기에 간다**(`site` · `fence_evacuate`). 이때 EC2가 살아 있어 relocator가 옛 실행 종료를 확인하지 못하고 `Held`로 멈추므로 사람이 본다(런북 21절 「Held 풀 때」). 지표로는 「EKS가 죽음」과 「EKS의 수집만 죽음」을 가를 수 없다(둘 다 같은 Agent를 지난다). 실제 동작은 아직 시험하지 않았다
- Agent Pod만 죽으면 Deployment가 곧 다시 띄워 2분 빈칸이 생기지 않는다. 다시 못 뜨는 경우(위 CPU 노드 사망 · 이미지 풀 실패)만 해당한다
- 알람 경로 자체(Mimir 룰 평가 · Alertmanager)가 죽으면 위 알람이 전부 안 온다 → Watchdog이 healthchecks.io로 가다 끊기면 그쪽에서 알린다

## 대시보드 (Grafana 폴더 「인프라」 · 「GPU」 · 「학습」)

레포의 JSON이 원본이다. `monitoring-cluster/storage/grafana/dashboards/<폴더>/*.json` → kustomize가 폴더마다 ConfigMap `grafana-dashboards-<폴더>`(`infra` · `gpu` · `training`)로 만들고 → Grafana 차트(`monitoring-cluster/values/grafana.yaml`의 `dashboardProviders` · `dashboardsConfigMaps`)가 디렉터리로 마운트한다. Grafana가 디렉터리를 주기적으로 다시 읽어 **재시작 없이 약 1분 안에 반영**된다(sidecar 안 씀).

아래 표에서 `gpu`는 「GPU」 폴더, `training-jobs` · `kueue` · `failover`는 「학습」 폴더, 나머지는 「인프라」 폴더다.

| uid | 제목 | 보는 것 | 변수 |
|---|---|---|---|
| `mon-stack` | 모니터링 스택 | 수집 대상 up · 알람(Watchdog · Firing) · 저장소 유입량 · 노드 디스크 · Alertmanager 발송 · blackbox ping | - |
| `mon-collect` | 수집 파이프라인 | Agent remote_write · WAL, Fluent Bit 출력, OTel 게이트웨이 큐 · 거절 | cluster |
| `pve-hosts` | Proxmox 호스트 | 5대 온도(5분 평균) · 자원 · nic0 · 배터리 · AC | host |
| `kafka-jmx` | Kafka 브로커 | 브로커 · 컨트롤러 · 파티션 복제 · 처리량 · 수집기(data-collector) lag · 요청 p99 · JVM | - |
| `k8s-nodes` | Kubernetes 노드 | 온프레 두 클러스터 노드 9대와 EKS 노드의 자원 · PSI · 디스크 · NIC · OOM · NTP. EKS 노드는 이름이 전부 `ip-…`라 범례 · 표 · 노드 목록에 종류(`node_role`: training = GPU 학습 · spare = GPU 예비 · system = CPU)를 붙여 보여 준다. 이 라벨은 수집 층 Agent의 `node-exporter` 잡이 노드 라벨에서 만든다 | cluster · node |
| `k8s-workloads` | Kubernetes 워크로드 | Pod 상태 · 재시작 · 대기 사유 · 마지막 종료 코드 · 워크로드 복제 · 학습 Pod | cluster · namespace |
| `vm-hosts` | Kafka · DB VM | Kafka 3대 · DB VM의 자원 · PSI · 루트 디스크(80 · 90% 선) · 디스크 IO · eth0 | host |
| `pfsense` | pfSense | 주 · 대기의 인터페이스 상태 · 트래픽(WAN · LAN · AWS VPN 터널) · 오류 · 드롭 · 게이트웨이/인터넷 ping · 상태 동기화(pfsync) · 자원 · 루트 디스크 | host |
| `postgres` | PostgreSQL | DB 접속(pg_up) · 연결 수(상태 · 사용자별) · 잠금 · 트랜잭션 · 캐시 적중률 · gpuf_data 테이블 크기 · 삽입 속도 · 죽은 행 · WAL · 체크포인트 | - |
| `gpu` | GPU | dcgm-exporter 지표를 노드 · GPU별로: 온도와 한계 3단(최대 동작 · 감속 · 차단) · 감속 사유 · 감속 시간 비율 · ECC · 페이지 폐기 · Xid(지표 + 커널 로그) · 사용률 · 메모리 · 전력 · 클럭 · PCIe 재시도 (MON-STD-01 ~ 05) | cluster · node |
| `training-jobs` | 학습 작업 | trainer :8000 지표를 작업 · 세대 · 랭크별로: 단계 · 현재 step과 체크포인트 step · 스텝 시간(평균) · loss · 스트래글러 비율(1.5 · 2.0 선) · 랭크별 계산 · 통신 · 데이터 대기 (MON-STD-08) | cluster · job_id · generation |
| `kueue` | Kueue | 관리 클러스터 + EKS의 큐: 대기 · 입장 Workload · 쿼터 예약으로 차례가 미뤄진 Workload · 입장 못 한 사유 · GPU 쿼터 사용 · 입장 대기 · 실행 시간 · LocalQueue. 리더 Pod 지표만 읽는다 | cluster |
| `failover` | 장애 복구 | 장애 1건마다 감지 · 분류 · 복구 시간(PostgreSQL `data.v_incidents`) · HOLD 목록(`data.v_recovery_held`) · 복구 컨트롤러 Ready · 재시작 · `gpu.fault` 소비 지연 · 분류기 처리 현황 · 펜싱 하트비트 (MON-STD-25 · 27 · 28 · 29) | - |

- **화면에서 고친 것은 저장되지 않는다**(`allowUiUpdates: false`). 고치는 흐름: 화면에서 편집 → 「Export → JSON」 → 레포 파일 교체 → 커밋 → 적용
- 새 대시보드는 `kustomization.yaml`에서 그 폴더 ConfigMap(`grafana-dashboards-<폴더>`)의 files에도 넣는다. lint가 JSON 문법 · `uid` · `title` · uid 중복을 본다
- 새 폴더는 `monitoring-cluster/values/grafana.yaml`의 `dashboardProviders` · `dashboardsConfigMaps`와 `kustomization.yaml`의 ConfigMap을 **같은 커밋**에 넣는다(없는 ConfigMap을 마운트하면 Grafana Pod가 뜨지 못한다). 폴더를 추가하면 Grafana Pod가 한 번 다시 뜬다
- 레코딩 룰은 만든 뒤부터만 계산된다. 「GPU」의 감속 시간 비율 · ECC SBE 증가 · PCIe 재시도는 2026-11-20 저녁 이전 구간이 비어 있다
- 「장애 복구」의 PostgreSQL 패널은 `grafana_ro` 계정으로 읽는다. HOLD 목록은 `recovery.held` 사건만 보이는 뷰 `data.v_recovery_held`를 읽는다(Data `db/008_recovery_held_view.sql`, GPU-252). 장애 목록의 「Pod 준비」는 원인 확정 → 새 세대 Pod 전부 Ready(`job.resumed`), 「복구」는 원인 확정 → 새 세대가 마지막 승인 step 다음 step을 실제로 진행한 때다(Data `db/010_incident_resume.sql`, GPU-289). Pod 준비만 있고 복구가 비면 Pod는 떴지만 학습이 이어지지 않은 것
- uid를 바꾸거나 파일을 지우면 옛 대시보드가 Grafana에 남을 수 있다(11/11 `mon-self` → 분리 때). 남아 있으면 화면에서 지운다
- 타일(폭 4칸) 제목은 한 줄로만 나오고 넘치면 "…"로 잘린다. 제목은 짧게, 자세한 뜻은 설명(ⓘ)에 둔다. 이름이 `_total`로 안 끝나는 카운터에 `increase()` · `rate()`를 쓰면 PromQL 안내 아이콘이 제목 칸을 차지하므로, 타일에서는 레코딩 룰(`monitoring-cluster/storage/mimir/rules/records.yml`)을 읽는다
- 색: 정상 `#73BF69` · 경고 `#FF9830` · 위험 `#F2495C` · 좋고 나쁨이 없는 값 `#8AB8FF`. 점선 임계선은 MON-STD에 값이 있는 패널에만 긋는다

## 설정을 바꿀 때

파일을 고쳐 `main`까지 머지하면 ArgoCD가 반영한다(머지 전 `scripts/deploy-k8s.sh --lint-only`). 아래 「반영」은 머지 뒤 일어나는 일이다.

| 바꾸는 것 | 파일 | 반영 |
|---|---|---|
| 스크레이프 대상 | `monitoring-cluster/storage/prometheus-agent/prometheus.yml` | ConfigMap 이름이 바뀌어 Agent가 다시 뜸(WAL은 PVC에 남음) |
| 알람 · 레코딩 룰 | `monitoring-cluster/storage/mimir/rules/*.yml` (+ `kustomization.yaml`의 files, `scripts/deploy-k8s.sh` lint의 파일 목록, 테스트는 `monitoring-cluster/storage/mimir/tests/`) | Mimir가 1분 안에 다시 읽음(재시작 없음) |
| Loki 알람 룰 (LogQL) | `monitoring-cluster/storage/loki/rules/*.yml` (+ `kustomization.yaml`의 `loki-rules` files) | Loki ruler가 1분 안에 다시 읽음(재시작 없음). 확인 `:3100/loki/api/v1/rules` |
| 대시보드 | `monitoring-cluster/storage/grafana/dashboards/<폴더>/*.json` (+ `kustomization.yaml`의 files) | Grafana가 1분 안에 다시 읽음(재시작 없음) |
| Mimir 설정 | `monitoring-cluster/storage/mimir/mimir.yaml` | Mimir 재시작(복제 1이라 그동안 수신 중단, Agent WAL이 버팀) |
| Alertmanager 라우팅 | `monitoring-cluster/values/alertmanager.yaml`의 `config` | Pod 재시작 |
| 데이터소스 | `monitoring-cluster/values/grafana.yaml` | Grafana 재시작 |
| 이미지 버전 | `monitoring-cluster/storage/` YAML의 image (+ `versions.env`) | kind에서 먼저 |
| 차트 버전 | `versions.env` **와** Gitops Application의 `targetRevision` 두 곳 | kind에서 먼저. 한쪽만 올리면 비상 경로와 ArgoCD가 서로 다른 버전을 깐다 |

## Kafka · DB VM 수집 (11/17)

Kafka VM 3대(.40~.42)와 DB VM(.50)에서 받는 것은 셋이다.

| 무엇 | 어디서 도나 | 잡 | 주로 보는 것 |
|---|---|---|---|
| OS 지표 | VM의 node-exporter(apt 패키지 1.7.0, `ansible/playbooks/service-vms.yml`) | `vm-host`(`host` = `kafka1`~`kafka3` · `db`) | CPU · 메모리 · 디스크 |
| 컨슈머 그룹 lag | 모니터링 클러스터 `kafka-exporter`(브로커 3대 :9092에 원격 접속, 평문) | `kafka-exporter` | `kafka_consumergroup_lag{consumergroup="data-collector"}` |
| PostgreSQL 상태 | 모니터링 클러스터 `postgres-exporter`(.50 `gpuf_data`, 계정 `postgres_exporter`, sslmode require) | `postgres-exporter` | `pg_up` · 연결 수 · DB 크기 |

- lag를 보는 이유: 수집기(관리 클러스터 `data-system/collector`)는 `/metrics`가 없어 밀리는지 알 방법이 lag뿐이다. 값 `-1`은 그 파티션에 커밋한 오프셋이 아직 없다는 뜻이라 룰 · 패널에서 거른다
- `pg_up`이 0이고 `up{job="postgres-exporter"}`가 1이면 exporter는 살아 있고 DB 접속만 안 되는 것이다. `kubectl -n monitoring logs deploy/postgres-exporter`에 이유가 나온다(비밀번호 · `pg_hba`는 모니터링 노드 .31~.33만 허용)
- **새 exporter를 붙이는 순서**: ① Secret(필요하면) → ② Gitops Application(+ kustomization 등록) → ③ 이 레포의 values · 스크레이프 잡을 main에. ③이 먼저 들어가면 Agent가 없는 대상을 긁어 5분 뒤 `MonitoringTargetDown`이 난다(11/17 kafka-exporter에서 19분 동안 `up` 0)
- VM 접속은 VM 이름과 같은 일반 계정 + sudo(`-k --ask-become-pass`). root SSH 로그인은 막혀 있다

확인:
```bash
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=up{job=~"vm-host|kafka-exporter|postgres-exporter"}'                          # 6개 1
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=kafka_consumergroup_lag_sum{consumergroup="data-collector"}'                  # 토픽마다 값
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=pg_up'                                                                        # 1
```

## pfSense 수집 (11/17)

pfSense 2대(주 .2 · 대기 .3)의 OS 지표만 받는다(박기현 합의: node-exporter만, 로그는 범위 밖).

| 무엇 | 값 |
|---|---|
| 설치 | pfSense 공식 패키지 `pfSense-pkg-node_exporter` 0.18.1_8(node_exporter 1.11.0), `ansible/playbooks/pfsense.yml`(대기 → 주) |
| 듣는 주소 | LAN 주소의 9100만(.2 · .3). 127.0.0.1 · CARP VIP(.1) · WAN에서는 응답하지 않는다. 플레이북이 `sockstat`으로 확인한다 |
| 잡 | `pfsense-host`, `host` = `pfsense` · `pfsense-standby`. 두 VM은 복제본이라 `nodename`이 둘 다 `pfSense` → 구분은 `host`로만 |
| 설정 위치 | pfSense `config.xml`의 `installedpackages/nodeexporter`(웹 화면 Services → Prometheus node_exporter와 같은 값). 패키지는 대기에 자동으로 따라가지 않아 두 대 모두에 실행한다 |

- FreeBSD라 지표 이름이 Linux와 다르다: 메모리는 `node_memory_{active,wired,free,size}_bytes`, CPU 모드는 `user · nice · system · interrupt · idle`. 인터페이스 상태는 `node_pfsense_interface_up`
- **CPU에 1분 주기 톱니가 보이는 것은 정상이다.** 패키지가 넣는 1분 cron(인터페이스 지표를 textfile로 쓰는 스크립트, nice 20)이 매분 0~15초에 돈다. 실측(11/17 20:02~20:11, 15초 구간): 대기(2코어) 평균 4.1% · 최대 7.0%(나머지 구간 0.2~1.3%), 주(10코어) 평균 0.5% · 최대 0.9%. `mode="nice"`는 이 구간에만 나온다. 패널은 1분 이상 평균으로 본다
- 접속: SSH 계정은 `admin`(메뉴가 뜨고 `8`이 셸) · `root`(바로 셸)뿐이고 비밀번호가 같다. Ansible은 `root`(`-k`). `pfsense` · `pfsense-standby`는 VM 이름이지 계정이 아니다
- **pfSense의 22 · 443을 반복해서 두드리지 않는다.** 로그인 실패 · 인증 없는 접속이 쌓이면 sshguard가 출발지 IP의 SSH · 웹을 몇 분 막는다(ping은 됨, 장비마다 따로). Tailscale 경유 접속은 전부 devoops(.90)로 보여 팀 전체가 같이 막힌다(11/17 19:10~19:27). 확인 · 해제는 Proxmox 콘솔에서 `pfctl -t sshguard -T show` · `pfctl -t sshguard -T delete 172.30.0.90`, 기록은 `grep -i sshguard /var/log/auth.log /var/log/system.log`

확인:
```bash
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=up{job="pfsense-host"}'                       # 2개 1
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=node_textfile_scrape_error{job="pfsense-host"}'  # 2개 0
```

## PVC에 남은 데이터를 S3로 올리기 (11/17에 한 것)

저장 백엔드를 filesystem에서 S3로 바꾸면 그 전 데이터는 PVC에만 남아 조회되지 않는다. 지우기 전에 올리면 살아난다. 앱은 멈추지 않는다.

공통: 앱과 **같은 노드**에 임시 Pod를 띄운다(PVC가 노드에 묶여 있다). PVC는 `readOnly`로 붙이고, 앱 Pod의 `aws-credentials` 사이드카 정의(args · 인증서 Secret)를 그대로 복사해 넣고, `amazon/aws-cli` 컨테이너에 `AWS_EC2_METADATA_SERVICE_ENDPOINT=http://127.0.0.1:9911/`를 준다(**끝의 `/` 필수**, 없으면 `Invalid endpoint`). 역할이 자기 접두어만 허용하므로 앱마다 따로 띄운다. 끝나면 Pod를 지운다.

| 앱 | PVC의 옛 데이터 | S3 위치 | 주의 |
|---|---|---|---|
| Loki 청크 | `/var/loki/chunks/fake/<스트림>/<base64 이름>` | `loki/fake/<스트림>/<from>:<through>:<checksum>` | 파일 이름이 base64로 싸여 있다. `base64 -d`로 푼 이름으로 올린다 |
| Loki 인덱스 | `/var/loki/chunks/index/index_<일>/…tsdb.gz` | `loki/index/index_<일>/…` | 그대로 복사. S3에 같은 날 테이블이 있어도 컴팩터가 다음 주기(10분)에 하나로 합친다(올리기 전 S3 쪽 파일 백업) |
| Mimir 블록 | `/data/blocks/anonymous/<ULID>/` | `mimir/anonymous/<ULID>/` | `deletion-mark.json`이 있는 블록은 건너뛴다(이미 합쳐진 원본). `chunks/` · `index` 먼저, **`meta.json`은 마지막**(반쯤 올라간 블록을 읽지 않게). `sparse-index-header` · `bucket-index.json.gz` · `markers/`는 안 올린다 |

- Loki는 올린 직후부터 조회된다(빈 테이블을 캐시하고 있던 날짜는 약 5분 뒤)
- Mimir는 컴팩터가 버킷 목록을 고치고(15분 주기) 저장소 게이트웨이가 다시 읽은 뒤(15분 주기)에 조회된다
- 확인은 올리기 전후로 같은 조회를 돌려 비교한다(Loki `sum(count_over_time({service_name=~".+"}[6h]))`, Mimir `count(up)`을 옛 시각으로). 조회가 확인된 뒤에 PVC의 옛 폴더를 지운다(Loki `/var/loki/chunks`, Mimir `/data/blocks`, Tempo `/var/tempo/traces/single-tenant`)

## 겪은 것 (11/09)

| 증상 | 원인 | 해결 |
|---|---|---|
| Mimir CrashLoop `open ./metrics-activity.log: permission denied` | activity tracker 기본 경로가 작업 디렉터리, 비루트는 못 씀 | `activity_tracker.filepath: /data/...` |
| Alertmanager 사이드카 ImagePull 실패(kind, arm64) | config-reloader 이미지에 arm64 없음 | `configmapReload.enabled: false` |
| Agent 로그 `out-of-order samples`(cadvisor) | cAdvisor가 타임스탬프를 붙여 줌 | `honor_timestamps: false` |
| `helm --wait`가 끝나지 않음(kind) | LoadBalancer IP가 안 나옴 | kind에서만 `service.type=ClusterIP` |
| blackbox ICMP `socket: operation not permitted`(실 노드만) | 비루트엔 NET_RAW가 실효되지 않고 노드 `ping_group_range = 1 0` | Pod sysctl `net.ipv4.ping_group_range` |
| `promtool check config`가 토큰 파일 없다고 실패 | lint 컨테이너엔 ServiceAccount 토큰이 없음 | lint 때 빈 파일 마운트 |
| 차트 다운로드 504, "chart is deprecated" | GitHub 릴리스 불안정, grafana 차트 레포 이전 | `CHART_CACHE`, `grafana-community` |

## 보안 메모 (11/09 결정 반영)

- **저장소 API에 인증이 없다.** `172.30.0.35`의 Mimir(9009: push · 조회 · 룰) · Loki(3100) · Tempo(4317/4318) · Alertmanager(9093)는 LAN 172.30.0.0/24와 사이트 간 VPN 뒤에 있다는 전제로 열려 있다. 그 망에 닿는 누구나 지표 · 로그를 넣거나 읽을 수 있다. 줄인 것: Loki 삭제 API 끔, gRPC · 조회 · jaeger 포트는 밖에 안 냄, blackbox는 ICMP만 · ClusterIP. **결정(11/09): 현 상태 유지.** 망에 닿는 것은 팀원 6명과 우리 AWS 계정뿐이고, 분류기 라우트는 `pipeline=failover` 라벨이 붙은 알람만 받게 할 예정이라(분류기를 올릴 때 추가) 라벨 없는 테스트 알람은 복구로 이어지지 않는다. 운영 환경이라면 pfSense에서 VPN 쪽 출발지 제한, NetworkPolicy, 앞단 프록시 인증 중 하나가 필요하다(하지 않음)
- **kubelet TLS 검증 생략**(`insecure_skip_verify`): kubelet 서버 인증서가 노드별 자체 서명이라 클러스터 CA로 검증할 수 없다. **결정(11/09): 그대로 둔다**(실습망에서 위험이 낮고 Agent 토큰은 읽기 전용). 고치는 방법은 IaC inventory에 `kubelet_rotate_server_certificates: true`(+ CSR 승인자)를 넣고 Kubespray를 다시 돌린 뒤 `ca_file`로 바꾸는 것이다. API 서버 proxy 경유는 `nodes/proxy` 권한이 필요해 더 넓어서 쓰지 않는다
- Agent의 RBAC는 읽기 전용(nodes · nodes/metrics · services · pods · endpointslices). `nodes/proxy` · secrets 없음
- Secret 값은 레포 · 셸 기록에 남기지 않는다(`create-secrets.sh`의 `read -s`)

## 분류기 (`classifier/` · `deploy/monitoring-cluster/classifier/`, 11/18)

Alertmanager가 보낸 원인 알람을 판정해 Kafka `gpu.fault`로 낸다. 설계와 판정 표는 `docs/classifier.md`.
**실 클러스터(모니터링 클러스터 `monitoring` 네임스페이스)에는 Argo CD가 올린다**(11/18): Application `gpu-monitoring-classifier` → Gitops 레포 `monitoring/onprem/classifier`. 그 overlay가 이 레포의 `deploy/monitoring-cluster/classifier`를 릴리스 태그로 참조하고 이미지 태그를 고정한다.

- **버전을 올릴 때**: 손으로 할 일이 없다(배포 봇 연결 11/19). `classifier/` · `schemas/fault-event.v1.json` · `.dockerignore` · `.github/workflows/ci.yml`이 바뀐 main 머지에서 `ci.yml`의 `deploy`가 Gitops overlay의 `newTag` · `digest`와 `?ref=vX.Y.Z`(매니페스트 base)를 같은 릴리스로 바꾼다. `deploy/monitoring-cluster/classifier`만 바뀐 머지는 이미지가 안 올라가 `deploy`도 돌지 않는다: 그때만 Gitops overlay의 `?ref=`를 손으로 올린다
  - **릴리스 노트 문구는 짧게**: 릴리스 설명(항목 요약을 이은 것)이 이미지 라벨 `org.opencontainers.image.description`으로 들어간다. 11/24 v1.32.0은 한글 670바이트에서 GHCR push가 500으로 4번 실패했고, 380바이트로 줄이자 성공했다(성공한 최대는 608바이트, 정확한 한도는 모름). 실패하면 main PR 본문 문구를 줄이고 **전체 재실행**(실패한 job만 재실행하면 설명이 그대로다)
- **pull secret**: 이미지 패키지가 비공개라 Secret `ghcr-pull`이 필요하다. Git에 없다. 관리 클러스터 `platform`의 것을 복사한다(값이 화면에 나오지 않는다):
  ```bash
  kubectl --kubeconfig <관리 클러스터 admin.conf> -n platform get secret ghcr-pull -o json \
  | jq 'del(.metadata.namespace,.metadata.uid,.metadata.resourceVersion,.metadata.creationTimestamp,.metadata.ownerReferences,.metadata.managedFields,.metadata.annotations)' \
  | kubectl --kubeconfig <모니터링 클러스터 admin.conf> -n monitoring apply -f -
  ```
- **알람이 들어오는 길**: Alertmanager 라우트 `pipeline=failover` + `signal=~"xid|pod_exit|node_lost|site|job_failed|straggler|spot"` → 웹훅 `http://classifier.monitoring.svc:8080/alerts`. 분류기 `ENABLED_SIGNALS`(Gitops)에 없는 신호는 받아서 버린다
- **받는 신호**: Gitops overlay의 `ENABLED_SIGNALS=xid,pod_exit,node_lost,site,job_failed,straggler,spot`(12/01부터 7개). Alertmanager 라우트와 이 값이 둘 다 있어야 그 신호로 사건이 나간다. 복구 컨트롤러가 실행 모드라 사건이 나가면 실제로 복구(재시작 · 이전 · 격리)가 일어난다
- **사이트 원인 구분 · 정상화**(GPU-220, **12/09부터 켜짐**): 사이트 신호를 VPN 단절(`network` · `hold`) / EKS 장애(`site` · `fence_evacuate`) / 원인 미확정(`site` · `hold`)으로 나눠 내고, 끊겼던 EKS의 지표가 돌아오면 정상화 사건(`site` · `none`)을 낸다. 근거는 `site-evidence-exporter`가 AWS API로 읽는 터널 · 인스턴스 상태다(`docs/classifier.md` 10절). **켜져 있는지**: `kubectl -n monitoring logs deploy/classifier | grep '"startup"'`의 `site_evidence: true`와 `signals`의 `site_recovered`. **끄는 법**: Gitops `monitoring/onprem/classifier/kustomization.yaml`에서 `SITE_EVIDENCE` 줄과 `ENABLED_SIGNALS`의 `site_recovered`를 같이 뺀다(분류기 Pod 2개가 다시 뜨고, 사이트 사건은 전부 `fence_evacuate`로 돌아간다). **전체 장애 시험 · EKS를 내리기 전에**: 알람 `SiteEvidenceStale`이 꺼져 있는지 본다(울리는 동안은 원인을 못 가려 전부 `hold`). EKS를 내릴 때는 지금처럼 펜싱부터 한다 — 켠 뒤에도 VPN이 살아 있는 채 인스턴스만 내리면 EKS 장애로 판정해 대피가 시작된다. 실제 장애로는 아직 확인 전이다(아래 ⑬ · 인스턴스 종료 방식 사이트 장애)
- **스트래글러**(11/26, GPU-296, **11/26 켬**): `FailoverStraggler`가 오면 분류기가 「남은 스텝 × (지금 step 시간 − 느려지기 직전 step 시간)」으로 손해를 계산해, 10분 이상 이어졌고 손해가 이전 비용(300초, 12/01 실측 뒤 900초에서 낮춤)의 2배 이상이면 `evacuate_preemptive`, 아니면 `hold`로 낸다(작업 · 세대 · 노드마다 1건, 근거는 사건의 `straggler_evidence`). Alertmanager 라우트의 `signal` 목록과 Gitops `ENABLED_SIGNALS`에 `straggler`가 둘 다 있어야 사건이 나간다(끄려면 둘 중 하나에서 뺀다). 복구 컨트롤러의 `straggler_auto_migration_enabled`가 꺼져 있는 동안은 어떤 사건이 가도 HOLD(#alerts-gpu `RecoveryHold`)다. 사건에 증거가 없으면 대장 Pod 로그의 `straggler.gain_unknown`을 본다
- **작업 실패 사건의 죽은 노드**(11/26, GPU-288): `job_failed` 알람이 오면 분류기가 Loki(`LOKI_URL`)에 한 번 물어 그 작업 · 세대 trainer 로그에서 가장 먼저 찍힌 `failed (exitcode` 줄을 찾고, 그 줄의 노드를 사건 `node`에 넣는다. 못 찾거나 Loki가 3초 안에 답하지 않으면 노드 없이 낸다(사건은 그대로 나간다). 사건에 노드가 비어 있으면 대장 Pod 로그의 `enrich.failed`(`what=failed_pod`)와 Grafana Explore에서 `{k8s_namespace_name="training", k8s_container_name="trainer", k8s_pod_name=~"job-<작업>-g<세대 4자리>-.+"} |= "failed (exitcode"`를 본다. 알람은 여전히 Alertmanager 웹훅으로만 들어온다
- **확인**: `kubectl -n monitoring get deploy classifier`(2/2) · `kubectl -n monitoring get lease classifier`(`HOLDER` = 지금 대장) · `kubectl -n monitoring logs <대장 Pod>` · 아래 지표
- **2개 중 하나만 처리한다**(대장, `docs/classifier.md` 7.1절). 대기 쪽은 받은 웹훅을 대장에게 넘기므로 `svc/classifier`로 보내면 어느 Pod에 닿든 대장이 처리한다. 로그 `event.published`는 대장에만 남는다
- **끄기**: 웹훅만 끊으려면 `monitoring-cluster/values/alertmanager.yaml`의 수신자 `classifier`에서 `webhook_configs`를 지운다. 분류기는 떠 있어도 알람이 안 오면 아무것도 내지 않는다

| 무엇 | 어디 |
|---|---|
| 코드 · 판정 표 | `classifier/classifier/` (`rules.yaml`이 표) |
| 단위 테스트 | `cd classifier && .venv/bin/python -m pytest` (처음엔 `python3.12 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt`) |
| 이미지 | `classifier/Dockerfile`, 빌드 컨텍스트는 레포 루트 |
| 매니페스트 | `deploy/monitoring-cluster/classifier` (복제본 2 · 노드마다 하나 · 하나씩 교체 · Lease용 ServiceAccount와 Role · ClusterIP), `deploy/kind/classifier` (임시 Kafka 포함) |
| 종단 검증 | `scripts/classifier-e2e-kind.sh` |
| 동시 다발 시험 (알람 N건을 한꺼번에) | `scripts/classifier-burst-kind.sh` — 위 스크립트가 만든 kind 환경을 쓴다. 결과 `docs/measurements/2026-12-02-classifier-burst.md` |

**종단 검증이 하는 일** (약 5분, 끝나면 `--delete`로 클러스터 삭제):

1. 워커 3대짜리 kind에 수집 층 · 분류기 · 임시 Kafka를 올리고, 작업 라벨이 붙은 가짜 Pod 3개를 띄운다(worker3는 9단계에서 끌 노드라 taint로 다른 Pod를 막는다)
2. 웹훅을 보내 응답을 확인한다: Xid 79 → 1건 발행 / 재전송 → 중복 / 분류기 재시작 뒤 재전송 → 중복 / 대기 쪽으로 보냄 → 대장이 처리 / 대장을 얼림 → 대기 쪽이 넘겨받고(초 측정) 재전송 → 중복 / `job.fenced` 뒤 Pod 종료 → 버림 / 기록 없는 Pod 종료 → 1건 발행 / Xid가 난 작업의 Pod 종료 → 버림
3. kind의 `gpu.fault`에서 메시지를 읽어 v1 스키마 · 봉투 · `rule_version` 헤더를 확인한다
4. GPU 노드 소실(11/24): worker3에 가짜 GPU와 작업을 두고 `docker stop` + Node 삭제 → 실제 Mimir에서 `FailoverGpuNodeLost` 식(대상만 `kind-test`로)이 잡는지 → 웹훅 → `isolate_migrate` 1건(`source=node` · `collector_healthy=true`), 재전송은 중복

알아 둘 것:

- **지표 · 로그가 실제 Mimir · Loki로 간다**(`cluster="kind-test"`). `deploy-k8s.sh --agents-kind`와 같은 방식이고, 분류기가 `job_id` · `collector_healthy`를 Mimir에서 읽기 때문에 필요하다. Kafka는 kind 안의 임시 브로커라 실제 브로커(`.40~.42`)에는 쓰지 않는다
- kubeconfig는 `$TMPDIR/classifier-e2e/kubeconfig`에 따로 둔다. 평소 쓰는 컨텍스트를 바꾸지 않는다
- **18080이 이미 쓰이고 있으면 바로 멈춘다**(11/24). 실제 분류기로 가는 port-forward(아래 ②)가 떠 있으면 `/healthz`는 응답하므로, 확인 없이 진행하면 시험 알람이 실제 `gpu.fault`로 나간다. 11/24 18:15에 이렇게 `cluster="kind-test"` 사건 2건이 실제로 나갔다
- kind 노드에는 `/var/log/journal`이 없어 Fluent Bit가 뜨지 못한다. 스크립트가 노드에 디렉터리를 만든다(`--agents-kind`만 따로 쓸 때도 같은 문제가 난다)
- `kind load docker-image`가 Docker의 containerd 이미지 저장소에서 실패해(`content digest ... not found`) 이미지를 파일로 저장해 넣는다

분류기 자체를 볼 지표(`/metrics`): `classifier_alerts_total{outcome}` · `classifier_events_published_total` · `classifier_lifecycle_healthy`(0이면 Pod 종료 신호가 전부 `hold`로 나간다) · `classifier_pending_pod_exits` · `classifier_leader`(1 = 대장. 대기 쪽은 0이고 `classifier_lifecycle_healthy`도 0이다). 모니터링 클러스터 Agent가 긁어(`job="classifier"`) Mimir에서 조회한다. 이상 알람은 위 「알람이 울리면」.

**사건의 trace 보기**(11/30, GPU-325): 분류기가 발행한 사건마다 trace 1개를 Tempo로 보낸다(span `gpu.fault` · `detect` · `classify`, 뜻은 `docs/classifier.md` 6.1절). trace-id = 사건의 `event_id`다.

- `event_id`는 분류기 로그 `event.published`나 `gpu.fault` 메시지에서 얻는다
- Grafana → Explore → 데이터소스 Tempo → TraceQL 칸에 `event_id`를 그대로 넣는다. 작업으로 찾으려면 `{ resource.service.name = "classifier" && span.job_id = "<작업 ID>" }`
- 맥에서 직접 조회는 안 된다. Tempo 조회 포트(3200)는 `172.30.0.35`에 열려 있지 않다(OTLP 4317 · 4318만). 필요하면 `kubectl get --raw "/api/v1/namespaces/monitoring/services/tempo-query-frontend:3200/proxy/api/traces/<event_id>"`
- trace가 안 보이면 `classifier_trace_export_failed_total`이 올랐는지, 분류기 시작 로그 `startup`의 `otlp`가 `none`이 아닌지 본다. trace가 없어도 판정 · 발행에는 영향이 없다

## 수집 층 (`deploy/cluster-common/` + 클러스터별 폴더) — 관리 클러스터 · EKS · 모니터링 클러스터(Fluent Bit만)에 올리는 것

저장소(위)가 아니라 **클러스터마다 하나씩 붙이는 쪽**. 배치 규약과 이유는 `docs/worker-agents.md`.

| 구성물 | 종류 | 버퍼 (관리 클러스터 hostPath `/var/lib/monitoring-agents/…`) | 보내는 곳 |
|---|---|---|---|
| kube-state-metrics v2.20.0 | Deployment ×1 | - | Agent가 긁음 |
| Prometheus Agent v3.15.1 | Deployment ×1 | WAL `prometheus-agent/` | Mimir `172.30.0.35:9009` |
| Fluent Bit 5.1.1 | DaemonSet (toleration Exists) | 책갈피 db · 미전송 청크 `fluent-bit/` | 게이트웨이 `otel-gateway:4318` |
| node-exporter 1.12.1 | DaemonSet (toleration Exists, hostNetwork · 노드 IP:9100) | - | Agent가 긁음 |
| OTel Collector contrib 0.164.0 | Deployment ×1 | file_storage 큐 `otel-gateway/` | Loki `172.30.0.35:3100/otlp` · Tempo `172.30.0.35:4317` |

- `monitoring-cluster/storage/`는 모든 클러스터 공통. 다른 것(cluster · site 이름, nodeSelector, 버퍼 디스크)만 `overlays/<클러스터>/`에서 patch. 클러스터 이름은 Deployment env `CLUSTER_NAME` · `SITE`로 들어가 Agent `external_labels` · 게이트웨이 `resource` 프로세서가 읽는다
- 적용은 **ArgoCD**(Gitops 레포 Application `gpu-monitoring-agents` → Monitoring main `deploy/manager-cluster`, automated). 이 스크립트는 kind만: `scripts/deploy-k8s.sh --agents-kind`(`kind create cluster --name agents-test` 뒤, 컨텍스트 kind-*만 허용). kind에서도 데이터는 실제 저장소로 간다(cluster 라벨 `kind-test`)
- lint(`--lint-only`)가 수집 층도 본다: promtool(Agent 설정) · `fluent-bit --dry-run` · `otelcol-contrib validate` · overlay 렌더
- Loki 라벨 이름은 `cluster`가 아니라 **`k8s_cluster_name`**(OTel 리소스 속성 `k8s.cluster.name`을 Loki가 그대로 인덱싱). 함께 라벨이 되는 것: `k8s_namespace_name` · `k8s_pod_name` · `k8s_container_name` · `service_name`(= 컨테이너 이름, 커널 로그는 `kernel`). `k8s_node_name` · `site` · `stream`은 structured metadata

확인:
```bash
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=up{cluster="onprem-manager"}'          # kubelet · cadvisor · kube-state-metrics · prometheus-agent · otel-gateway · fluent-bit · node-exporter(노드마다 1) · annotated-pods
curl -sG "http://$V:3100/loki/api/v1/label/k8s_namespace_name/values" --data-urlencode 'query={k8s_cluster_name="onprem-manager"}'
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=otelcol_exporter_queue_size{cluster="onprem-manager"}'   # 0이 정상, 쌓이면 저장소 쪽 문제
```

네트워크 플러그인 · CoreDNS 지표(12/15 추가, GPU-421): job `coredns`(`kube-system`의 `k8s-app=kube-dns` Pod `:9153`, 어느 클러스터든. Pod당 약 200 샘플)와 job `aws-node`(EKS만, 노드마다 `:61678`, `awscni_*`). 확인은 `up{cluster="eks-a", job=~"aws-node|coredns"}` — `aws-node`가 0이면 그 노드의 61678이 보안 그룹에 막혀 있는지 본다

### Kueue 지표 수집 (11/17)

Agent의 `kueue` 잡(`monitoring-cluster/storage/prometheus-agent/prometheus.yml`)이 `kueue-system`의 Kueue 컨트롤러 Pod `:8443/metrics`를 긁는다. base에 있어서 Kueue가 있는 클러스터면 그대로 붙고, 없으면 타깃이 0개다.

- 8443은 HTTPS + 토큰 인증이다. Agent ServiceAccount에 `/metrics` 읽기 권한(`rbac.yaml`의 nonResourceURLs)이 이미 있어 RBAC는 바꾸지 않았다
- 인증서 검증은 건너뛴다(kubelet 잡과 같은 방식). 검증하려면 Kueue 쪽에 cert-manager 연동을 켜야 한다. 토큰은 읽기 전용이다
- 관리 클러스터는 Kueue Pod 3개가 **모두 같은 큐 지표를 낸다** → 그냥 `sum`하면 3배가 된다. 패널 · 룰에서는 `replica_role="leader"`로 고른다
- 큐별 쿼터 · 사용량(`kueue_cluster_queue_nominal_quota` · `kueue_cluster_queue_resource_usage`)은 Kueue 설정 `metrics.enableClusterQueueResources: true`가 있어야 나온다(Gitops `onprem/multikueue/kueue/values.yaml` · `eks/scheduling/base/kueue-values.yaml`, 11/17 켬)
- 입장 대기 시간(`kueue_admission_wait_time_seconds`) · 입장 누적(`kueue_admitted_workloads_total`)은 잡이 한 번 입장해야 시계열이 생긴다
- `kueue_*` 말고 컨트롤러 내부 지표(`controller_runtime_*` · `workqueue_*` · `go_*`)도 같이 들어온다(Pod당 약 1,700 시계열). 거르지 않는다

확인:
```bash
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=up{cluster="onprem-manager", job="kueue"}'                                           # 3개 1
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=kueue_cluster_queue_nominal_quota{cluster="onprem-manager", replica_role="leader"}'   # 큐마다 1줄
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=kueue_pending_workloads{cluster="onprem-manager", replica_role="leader"}'             # 대기 잡 수
```

### MultiKueueCluster 펜싱 라벨 (11/24, GPU-220)

관리 클러스터 KSM만 CustomResourceState로 MultiKueueCluster를 읽는다(`manager-cluster/ksm-custom-resources.yaml`). EKS를 끄기 전 OFF 절차(K8s `scheduling/ops/README.md`, `eks_gate.py fence`)가 붙이는 `devoops/fenced=true`를 사이트 알람(`FailoverSiteDown`)이 보고, 펜싱된 클러스터는 수집이 끊겨도 울리지 않는다.

- 객체마다 한 줄 `kube_customresource_multikueuecluster_info{name="eks-a"}`. 라벨이 있을 때만 `fenced="true"`가 붙는다. `fenced`를 info 안에 두면 라벨 없는 객체는 줄 자체가 안 나와 「안 붙음」과 「수집 안 됨」을 못 가린다(kind에서 확인)
- KSM 권한에 `multikueueclusters` · `customresourcedefinitions` 읽기를 overlay에서 더했다. `--resources` 목록이 있어도 사용자 정의 리소스는 켜진다
- **fence를 빼먹고 EKS를 내리면 사이트 알람이 울리고, 11/25부터는 분류기로 가서 그 EKS에 작업이 있으면 사이트 장애 사건(`fence_evacuate`)이 나간다.** 끌 때는 꼭 `eks_gate.py fence`로 붙인다: 이 명령이 `devoops/fenced-by=eks-off` 표시를 같이 붙여야 EKS를 다시 만들었을 때 디스패처가 펜싱을 스스로 푼다(디스패처 2.6.0, GPU-277). `kubectl label`로 손으로 붙인 펜싱은 표시가 없어 안 풀린다(11/26에 손으로 풀었다 → `eks_gate.py on-check --unfence`)

확인:
```bash
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=kube_customresource_multikueuecluster_info{cluster="onprem-manager"}'   # eks-a · b · c 3줄, 펜싱된 것만 fenced="true"
```

### 쿼터 예약으로 차례가 미뤄진 Workload (11/30, GPU-251)

디스패처의 쿼터 예약(ADR-41, K8s `scheduling/dispatcher/quota_hold.py`)은 오래 굶은 잡이 먼저 쿼터를 받도록 다른 대기 잡의 차례를 잠시 미룬다. 미룰 때 그 Workload에 `spec.active=false`와 어노테이션 `devoops/held-for`(지켜 주는 잡의 `namespace/name`) · `devoops/held-at`을 한 번에 붙이고, 굶던 잡이 쿼터를 받으면 되돌린다. `active=false`인 잡은 `kueue_pending_workloads`에서 빠지므로 관리 클러스터 KSM이 따로 지표로 낸다(`manager-cluster/ksm-custom-resources.yaml`).

- 미뤄진 Workload만 한 줄 `kube_customresource_workload_held_time{name, namespace, queue, held_for, active}`, 값 = 미룬 시각(초). `held-at`이 없는 Workload는 줄이 없다
- **조회할 때 `active="false"`를 같이 건다.** 해제 도중 어노테이션만 남은 순간은 `active="true"`로 나온다. backoff 초과처럼 `held-for` 없이 비활성인 잡은 줄이 없다(kind에서 Workload 4개로 확인)
- 「Kueue」 대시보드의 타일 「차례 미룸」과 표 「차례 미룸 (쿼터 예약)」이 이 지표를 쓴다. 고장이 아니라서 알림 룰은 없다
- KSM 권한에 `workloads` 읽기를 overlay에서 더했다

확인:
```bash
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=kube_customresource_workload_held_time{cluster="onprem-manager", active="false"}'   # 미뤄진 잡마다 1줄, 없으면 빈 결과
```

### 모니터링 클러스터 자신의 로그 (`monitoring-cluster/logs`)

모니터링 클러스터에는 수집 층 중 **Fluent Bit만** 올린다. 지표 쪽(Agent · kube-state-metrics · node-exporter)은 저장 층(`deploy/monitoring-cluster/storage` · `monitoring-cluster/values/`)에 이미 있다.

- OTel 게이트웨이를 두지 않고 Loki OTLP(`172.30.0.35:3100/otlp`)로 직접 보낸다: 트레이스를 내는 앱이 없고 Loki가 같은 클러스터라 버퍼 이득이 작다. 그래서 설정 파일을 따로 둔다(`monitoring-cluster/logs/fluent-bit.yaml`, 입력 · 필터는 `cluster-common`과 같고 출력만 다름)
- 라벨은 `k8s_cluster_name="monitoring"` · `service_name`(`pod` | `kernel` | `journal`) 둘뿐이다. Fluent Bit은 리소스 속성에 고정 값만 넣을 수 있어서, 네임스페이스 · Pod · 컨테이너 이름은 structured metadata(`kubernetes_namespace_name` · `kubernetes_pod_name` · `kubernetes_container_name` · `kubernetes_host`)로 들어간다 → **관리 클러스터와 조회 방법이 다르다**
- 적용은 ArgoCD(Gitops 레포 Application `gpu-monitoring-logs`, 자동 sync · prune/selfHeal 끔). `deploy-k8s.sh`는 lint(`--dry-run` · overlay 렌더)만 하고 적용하지 않는다
- kind 노드는 journald가 `/run/log/journal`에 있고 커널 메시지가 없다 → kind에서 볼 때는 렌더 결과의 `path`를 바꾸고 `systemd_filter`를 떼야 저널 출력 경로를 확인할 수 있다

확인:
```bash
curl -sG "http://$V:3100/loki/api/v1/query_range" --data-urlencode 'query={k8s_cluster_name="monitoring", service_name="pod"} | kubernetes_namespace_name="monitoring" | kubernetes_container_name="loki"' --data-urlencode limit=5
curl -sG "http://$V:3100/loki/api/v1/query" --data-urlencode 'query=sum by (_HOSTNAME) (count_over_time({k8s_cluster_name="monitoring", service_name="kernel"}[1h]))'   # 노드 3대
curl -sG "http://$V:3100/loki/api/v1/query" --data-urlencode 'query=sum by (_HOSTNAME, _SYSTEMD_UNIT) (count_over_time({k8s_cluster_name="monitoring", service_name="journal"}[1h]))'   # 노드 3대 × etcd · kubelet · containerd
curl -sG "http://$V:9009/prometheus/api/v1/query" --data-urlencode 'query=up{cluster="monitoring", job="fluent-bit"}'                                                    # 3개 1
```

노드 서비스 로그(11/20 추가, GPU-139): etcd(Kubespray가 Pod가 아니라 systemd로 띄움) · kubelet · containerd는 `/var/log/containers`에 없어 Pod 로그로는 안 잡힌다. 세 클러스터 모두 저널에서 이 셋만 골라 `service_name="journal"`로 보낸다(Proxmox 호스트와 같은 값, 유닛은 `_SYSTEMD_UNIT`). EKS는 etcd가 AWS 관리라 kubelet · containerd만. 실행 명령줄(`_CMDLINE` · `_EXE`)은 보내지 않는다. 관리 클러스터 · EKS 조회는 `{k8s_cluster_name="onprem-manager", service_name="journal"} | _SYSTEMD_UNIT="etcd.service"`

EKS 네트워크 플러그인 파일 로그(12/15 추가, GPU-421): `aws-node`의 상세 로그는 컨테이너 로그가 아니라 노드 파일 `/var/log/aws-routed-eni/ipamd.log`(IP · ENI 할당) · `plugin.log`(Pod 네트워크 붙이기)에 있다. 둘을 `service_name="aws-cni"`로 보낸다. 조회는 `{k8s_cluster_name="eks-a", service_name="aws-cni"} | k8s_node_name="ip-…" | log_file=~".*plugin.log"`. 줄 시각은 Fluent Bit이 읽은 시각이라 노드가 뜬 직후 구간은 본문 JSON의 `ts`로 본다

쿠버네티스 이벤트(12/15 추가, GPU-421): API 서버에는 약 1시간만 남으므로 게이트웨이가 watch로 받아 `service_name="k8s-events"`로 Loki에 보낸다(관리 클러스터 · EKS. 모니터링 클러스터는 게이트웨이가 없어 안 한다). 본문 = 이벤트 메시지, 나머지는 structured metadata(`k8s_event_reason` · `k8s_object_kind` · `k8s_object_name` · `k8s_namespace_name` · `severity_text`). 조회는 `{k8s_cluster_name="eks-a", service_name="k8s-events"} | k8s_object_name=~"job-<id>.*"`, 경고만 볼 때는 `| severity_text="Warning"`. 게이트웨이가 뜬 뒤에 생긴 이벤트만 오므로 게이트웨이가 죽어 있던 동안의 이벤트는 빠진다

겪은 것 (11/10, kind):

| 증상 | 원인 | 해결 |
|---|---|---|
| `otelcol validate`: `yaml: did not find expected ',' or '}'` | flow 매핑 `{value: ${env:X}}`의 `:`·`}` | `"${env:CLUSTER_NAME}"` 따옴표 |
| `file_storage: directory must exist` (lint만) | 컨테이너 단독 실행엔 hostPath가 없음 | `create_directory: true` |
| 게이트웨이 경고 `"otlphttp" alias is deprecated` | 0.164에서 exporter 이름 변경 | `otlp_http` · `otlp_grpc` |
| Loki에 Fluent Bit 자기 로그가 매초 1줄 | OTLP 출력이 요청마다 `HTTP status=200`을 info로 찍음 | `log_level: warn` |
| Loki 메타데이터에 `_p` · `time` | cri 파서 잔여 필드 | 게이트웨이 transform에서 `delete_key` |
| Fluent Bit 첫 10초 `no upstream connections` | 게이트웨이보다 먼저 떴음 | 정상. 재시도 뒤 전부 전송(버퍼가 일하는 모습) |

## EKS 수집 층 (`deploy/eks`, 11/18)

EKS 워커 클러스터(eks-a · eks-b · eks-c)에 올리는 묶음. 공통 수집 층(`base`) + dcgm-exporter(`gpu`). 배치 규약은 `docs/worker-agents.md`.
EKS는 비용 때문에 켰다 끈다. 그래서 **클러스터 이름을 파일에 적지 않고** ConfigMap `monitoring/monitoring-cluster-info`의 `CLUSTER_NAME`으로 받는다.

| 무엇 | 어디에 | 비고 |
|---|---|---|
| Agent · KSM · OTel 게이트웨이 | CPU 노드 (`workload=system`, t3.large 1대) | GPU 노드는 스팟이라 회수되면 수집이 같이 죽는다. 버퍼는 hostPath |
| Fluent Bit · node-exporter | 전 노드 | 어떤 taint든 통과 |
| dcgm-exporter 4.8.4 | GPU 노드 (`devoops/gpu=true`) | 수집 5초. Agent의 `annotated-pods` 잡이 긁는다(`job="annotated-pods"`). 메모리는 내장 엔진일 때 T4에서 약 435MiB(한도 1Gi, 256Mi에서는 OOMKilled 반복) |
| ↳ 사이드카 `nv-hostengine` (11/20~) | dcgm-exporter Pod 안 | DCGM 엔진(`ghcr.io/devoops-team/dcgm-hostengine`). exporter는 `-r localhost:5555`로 여기에 붙는다. `dcgmi`로 Xid를 주입하려고 뺐다(아래 「장애 주입」 ③). EKS는 ECR pull-through 캐시 주소(`947027666399.dkr.ecr.us-east-2.amazonaws.com/ghcr/devoops-team/dcgm-hostengine`)로 노드 역할 권한으로 받는다 — `ghcr-pull` 불필요 (GPU-396, IaC GPU-397) |
| spot-notice-exporter (11/27, GPU-219) | GPU 노드 (`devoops/gpu=true`) | 그 노드 IMDS `spot/instance-action`을 5초마다 읽어 스팟 회수 예고를 :9105로 낸다(`spot_interruption_notice_timestamp_seconds`는 예고가 있을 때만, `spot_notice_imds_ok`는 늘). 스크립트는 ConfigMap(`deploy/eks/spot-notice-exporter/exporter.py`), 이미지는 공개 `python`. 같은 `annotated-pods` 잡. 12/01 실제 EKS에서 IMDS를 읽는 것 확인(`spot_notice_imds_ok` 1, 실제 회수 4건). 재조정 권고(IMDS `events/recommendations/rebalance`)도 읽어 권고가 있는 동안 `spot_rebalance_recommendation_timestamp_seconds`(권고 시각)를 낸다 — 알람은 없고 분류기가 작업 실패의 원인을 가릴 때만 본다(권고 + cordon이면 `infra`) |
| 학습 Pod의 trainer 지표 (`train_*`, :8000) | 학습 Pod (`training` 네임스페이스) | 같은 `annotated-pods` 잡. 어노테이션은 Backend가 JobSet Pod 템플릿에 붙인다(Backend v1.7.0부터). 우리 쪽 설정은 없다 |

**올라가는 길**

- 평소: 클러스터가 뜨면 Gitops ApplicationSet `gpu-eks-monitoring`이 `gpu-eks-monitoring-<이름>`을 만들어 자동 적용한다. 이름은 ArgoCD 클러스터 이름이 그대로 들어간다
- 손으로(ApplicationSet이 안 될 때): 레포의 같은 overlay에 이름만 넣어 적용한다

```bash
# KUBECONFIG는 그 EKS 것. 이름은 eks-a · eks-b · eks-c 중 하나
kubectl kustomize deploy/eks | sed 's/CLUSTER_NAME: unset/CLUSTER_NAME: eks-a/' | kubectl apply -f -
```

이름이 안 들어간 채로 뜨면 지표가 `cluster="unset"`으로 들어온다 → `count(up{cluster="unset"})`이 0인지 본다.
pfSense의 IPsec 인바운드(EKS 172.28.0.0/16 → `172.30.0.35` 9009 · 3100 · 4317 · 4318)는 IaC `GPU-149`로 들어가 있다.

**EKS가 뜬 날 확인 순서** (위에서부터. 앞이 안 되면 뒤는 볼 것이 없다)

| # | 무엇 | 어떻게 | 기대 |
|---|---|---|---|
| 1 | ArgoCD 앱 | 관리 클러스터 `kubectl -n argocd get application \| grep eks-monitoring` | 클러스터마다 하나, Synced · Healthy |
| 2 | 수집 대상 | `count by (cluster, job) (up{cluster=~"eks-.*"} == 1)` | `prometheus-agent` 1 · `kube-state-metrics` 1 · `otel-gateway` 1 · `fluent-bit` 6 · `node-exporter` 6 · `kubelet` 6 · `cadvisor` 6 |
| 3 | 이름 주입 | `count(up{cluster="unset"})` | 0 |
| 4 | dcgm-exporter | `count by (cluster) (DCGM_FI_DEV_GPU_TEMP)` | 클러스터마다 5. 사이드카는 GPU를 못 받아도 「GPU 0개」로 뜨므로 Pod Running이 아니라 이 개수로 본다. 0이면: `kubectl -n monitoring get pods -l app.kubernetes.io/name=dcgm-exporter`(2/2인지) · `ImagePullBackOff`면 `describe pod`의 pull 오류와 `aws ecr validate-pull-through-cache-rule --ecr-repository-prefix ghcr`(GHCR 토큰 만료 여부, IaC `terraform/docs/REGISTRY-CACHE.md`) · `logs <Pod> -c nv-hostengine` · `logs <Pod> -c dcgm-exporter`. 못 고치면 사이드카 PR(#172)을 되돌린다 |
| 5 | dcgm 라벨 이름 | `DCGM_FI_DEV_GPU_TEMP{cluster="eks-a"}`의 라벨 | `node` · `UUID`가 있다. 다르면 `classifier/classifier/enrich.py`의 `GPU_METRIC` 조회를 고친다(커널 로그 경로와 DCGM 경로의 중복 제거가 여기에 달렸다) |
| 6 | 노드 라벨 | `kube_node_labels{cluster="eks-a"}` | `label_topology_kubernetes_io_zone` · `label_node_kubernetes_io_instance_type` |
| 7 | 커널 로그 | Loki `{k8s_cluster_name="eks-a", service_name="kernel"}` | GPU 노드에서 줄이 온다. 안 오면 AL2023 NVIDIA AMI의 journald 위치(`/var/log/journal`)를 본다 |
| 8 | T4가 내는 지표 | `DCGM_FI_DEV_GPU_MAX_OP_TEMP` · `SLOWDOWN_TEMP` · `SHUTDOWN_TEMP` · `DCGM_FI_DEV_THERMAL_VIOLATION` · `POWER_VIOLATION` | 값이 나오는지(MON-STD-01 · 02의 전제). 안 나오는 것을 적어 둔다 |
| 9 | 학습 Pod 라벨 | `kube_pod_labels{cluster="eks-a", label_devoops_job_id!=""}` | 학습 Pod마다 `label_devoops_job_id` · `label_devoops_generation` |
| 10 | trainer 지표 | `train_step_seconds_count{cluster="eks-a"}` | rank마다. `docs/training-metrics.md`의 8개 |
| 11 | 분류기(노트북) | 아래 명령으로 띄워 Xid · Pod 종료 웹훅을 실제 노드 · Pod 이름으로 보낸다 | `job_id` · `generation` · `az` · `gpu_uuid`가 채워지고 `collector_healthy=true` |

```bash
# 11번: Kafka 없이(화면에만 찍는다) 실제 Mimir를 읽게. 실제 gpu.fault에는 쓰지 않는다
cd classifier && MIMIR_URL=http://172.30.0.35:9009 .venv/bin/uvicorn classifier.app:create_app --factory --port 18080
```

내릴 때: 먼저 `eks_gate.py fence`(K8s `scheduling/ops/README.md` OFF 절차)로 펜싱한다. 펜싱된 EKS는 `FailoverSiteDown`에서 빠진다 = 이것이 일부러 내린 것과 장애를 구분하는 방법이다(11/24, 위 「MultiKueueCluster 펜싱 라벨」). 펜싱 없이 내리면 `FailoverSiteDown`이 뜨고(11/19에는 약 8분) 그 EKS에 작업이 있으면 분류기가 사이트 장애 사건을 낸다. `MonitoringTargetDown`은 뜨지 않는다(대상이 사라질 뿐 `up == 0`이 생기지 않는다).

**11/19 첫 테스트 결과**: 1 ~ 10번 확인, 11번은 장애 주입 날. 값과 타임라인은 `docs/measurements/2026-11-19-eks-first-test.md`.

**겪은 것 (11/19)**

- **dcgm-exporter 10대가 전부 재시작 반복**: `up{container="dcgm-exporter"} == 0`, KSM 마지막 종료 사유 `OOMKilled`. 한도 256Mi가 실제 사용량(약 435MiB)보다 작았다. kind에는 GPU가 없어 볼 수 없던 값이다
- **`train_*` 지표 0건**: 학습은 도는데 `up{namespace="training"}`이 없으면 학습 Pod에 `prometheus.io/scrape` 어노테이션이 없는 것이다(Backend jobspec). 이미 떠 있는 Pod에는 나중에 붙지 않는다. 새로 제출한 작업부터
- **`recovery_*` 지표 0건**: 복구 컨트롤러 Pod도 같은 어노테이션이 없었다. 「알람이 조용하다」와 「지표가 아예 안 들어온다」는 Mimir에서 `up`으로 구분한다
- **EKS 노드 이름이 전부 `ip-…`**: node-exporter 지표에 `node_role`(training · spare · system)을 붙였다. 붙기 전(11/19 16:55 이전) 구간을 걸친 그래프는 같은 노드가 선 두 개로 보인다

### 격리된 GPU 노드 검사 틀 (`deploy/eks/gpu-check/`, 12/02, GPU-335)

relocator가 스트래글러로 격리한 노드의 GPU가 지금도 느린지 재는 Job의 틀이다. **여기서는 Job을 만들지 않는다** — 틀만 ConfigMap으로 두고, 만들고 결과를 읽어 격리를 풀지 · 교체할지 정하는 것은 relocator다(GPU-341, relocator 2.23.0부터 — Job 이름은 relocator가 `gpu-check-<해시>`로 바꾼다).

| 항목 | 값 |
|---|---|
| ConfigMap | 각 EKS `monitoring/gpu-check-job-template` (이름에 해시 없음), 키 `job.yaml` |
| 바꿔 넣는 문자열 | `NODE_NAME` 두 군데(Job 이름 · nodeSelector) |
| 하는 일 | 그 노드 GPU 1장으로 4096×4096 행렬 곱을 20초, 초당 횟수를 센다 |
| 결과 | 컨테이너 종료 코드 `0` 통과 · `10` 느림 · 그 밖 오류, 같은 내용이 종료 메시지와 로그에 JSON 한 줄. 300초 안에 못 끝나면 `DeadlineExceeded` |
| 치우기 | 끝나고 10분 뒤 스스로 지워진다 |

- **결과 보기**: 통과 = `kube_job_status_succeeded{namespace="monitoring", job_name=~"gpu-check-.*"} == 1`, 미통과(느림 · 오류) = `kube_job_status_failed{…, reason="BackoffLimitExceeded"} == 1`, 시간 초과 = 같은 지표의 `reason="DeadlineExceeded"`. KSM은 종료 코드를 안 내므로 **느림인지 오류인지 · 초당 횟수는 검사 Pod 로그의 JSON 한 줄**(Loki, `"check": "gpu_speed"`)로 본다. Job이 지워지면 지표도 같이 사라진다(10분)
- **격리 원인**: EKS KSM이 노드 주석 하나만 낸다 → `kube_node_annotations{annotation_devoops_faulty_reason="straggler"}`
- **손으로 돌려 보기**: `kubectl -n monitoring get cm gpu-check-job-template -o jsonpath='{.data.job\.yaml}' | sed "s/NODE_NAME/$NODE/g" | kubectl create -f -` → `kubectl -n monitoring logs job/gpu-check-$NODE`
- **확인한 것(kind, 12/02)**: 틀이 서버 검증을 통과하고 cordon + `devoops/faulty` 노드에 뜬다 · 오류 경로(종료 코드 1 + 종료 메시지) · 위 KSM 지표 모양
- **확인한 것(eks-a 예비 노드 `g4dn.xlarge`, 12/02 13:16 ~ 13:20)**: 정상 = 32.81회/초 · 종료 코드 0 · `kube_job_status_succeeded` 1 · 검사 로그가 Loki에 옴(`service_name="gpu-check"`). 클럭 300 MHz 제한(`fault-injection/gpu-clock-pod.yaml`) = 6.05회/초 · 종료 코드 10 · Job `Failed`(`BackoffLimitExceeded`). 기준 20회/초는 그대로 둔다(정상 · 느림 사이). 걸린 시간 = 새 노드 첫 실행 2분 15초(이미지 받기), 이미지가 있으면 약 30초

## 장애 주입 (11/20, GPU-92)

주입은 세 가지다(④ 노드 종료 · ⑤ 클러스터는 절차 초안만 있다). ① trainer 강제 종료(학습 Pod 장애, 룰부터 전부 실제 경로) ② 한송이 시나리오 Xid 79 → 48(분류기에 시험 알람을 직접 넣음, 룰은 건너뜀) ③ `dcgmi`로 DCGM 엔진에 Xid를 넣음(GPU 고장, 룰부터 실제 경로).
③은 dcgm-exporter 사이드카가 GPU를 잡았을 때만 한다(「EKS가 뜬 날 확인 순서」 4번). 순서는 ① → ② → ③.

**EKS 주입 Pod는 원본 YAML로 올라가지 않는다(2026-12-10부터).** 개인 권한을 `DevOopsGpuFaultOperator`로 좁히면서(기현) `monitoring`의 `net-block` · `gpu-clock` · `xid-test`만, GPU 노드 선택(`devoops/gpu=true`) · `automountServiceAccountToken: false` · `activeDeadlineSeconds: 7200`을 더한 모양만 허용한다. 아래의 `sed … | kubectl apply`는 거부된다 → 기현이 준 틀(lab `fault-injection/eks-fault-pods-20261210/`, `python3 -I prepare_fault_pod.py net-block --node <노드> | kubectl apply -f -`)로 올린다. kubeconfig는 주입용 `~/.kube/eks-<a|b>-fault.yaml`(AWS 프로필 `devoops-fault`). 클러스터를 다시 만들면 EKS 접근 등록이 빠진다(기현에게 다시 요청).

**주입 전에 복구 컨트롤러의 모드를 확인한다**(Gitops `onprem/controllers/recovery-controller/overlays/onprem/config.json`의 `mode` · `execution_enabled`). 실행 모드면 주입할 때 실제로 복구(새 세대 제출 · 노드 격리)가 일어나므로 주입마다 한송이에게 먼저 알리고 순서를 맞춘다. 격리 해제는 한송이가 한다. observe면 `gpu.fault` 발행까지만 보이고 아래 표의 복구 줄(T4 · T5)은 나오지 않는다(11/23이 그랬다).

**준비** (위 「EKS가 뜬 날 확인 순서」 1 ~ 10이 끝난 뒤)

1. 학습 작업 하나(eks-a, 2랭크 이상)를 띄우고 `train_*` 지표가 들어오는지 본다(10번)
2. 첫 체크포인트 승인(`job.lifecycle`의 `checkpoint.approved`) 뒤에 주입한다. 그 전이면 복구할 체크포인트가 없다
3. 띄워 둘 것: Alertmanager `http://172.30.0.35:9093` · Grafana · 아래 시각 기록표
4. 주입 시각은 누를 때 `date '+%T'`로 적는다(KST)

### EKS에 kubectl로 붙기

EKS API는 사설 주소만 열려 있어 노트북에서 바로 닿지 않는다. 온프레 관리 클러스터 master1을 거치는 SOCKS 터널로 들어간다(IaC `terraform/run.sh --proxy`와 같은 방식).
권한은 따로 받을 것이 없다: Terraform이 SSO 관리자 역할(`AWSReservedSSO_AdministratorAccess_…`)을 클러스터 관리자로 등록한다(IaC `terraform/modules/eks/access.tf`).

처음 한 번: AWS 프로필 `devoops`(IaC `run.sh` 기본값과 같은 이름)

```bash
aws configure sso --profile devoops
#   SSO session name: devoops (노트북 안 별명)
#   SSO start URL: Confluence 「7. 접속 정보」의 포털 주소 (끝의 /#/는 뺀다), SSO region: 주소 안의 리전(ap-northeast-2)
#   계정 947027666399 → 역할 AdministratorAccess, 기본 region us-east-2
aws sts get-caller-identity --profile devoops   # Arn에 AWSReservedSSO_AdministratorAccess
```

EKS가 뜬 날마다:

```bash
aws sso login --profile devoops                 # 로그인은 하루쯤 지나면 만료된다
ssh -N -D 1080 master1@172.30.0.11              # 별도 터미널에서 띄워 둔다. 비밀번호를 물으므로 Claude Code의 !로는 안 된다.
                                                # 비밀번호 뒤 아무것도 안 나오고 멈춘 것처럼 보이면 열린 것(-N = 통로만). 닫으면 끊긴다
aws eks update-kubeconfig --name devoops-prod-eks-a --region us-east-2 --profile devoops --kubeconfig ~/.kube/eks-a.yaml
# EKS를 내렸다 올리면 API 주소가 바뀐다. 옛 파일로는 터널 쪽에 `open failed: … Name or service not known`만 찍힌다 → 옛 파일을 치우고 위 줄부터 다시
# 프록시는 환경 변수가 아니라 kubeconfig에 넣는다: HTTPS_PROXY로 걸면 토큰을 받는 aws eks get-token까지 SOCKS를 타다 실패한다
kubectl --kubeconfig ~/.kube/eks-a.yaml config set-cluster \
  "$(kubectl --kubeconfig ~/.kube/eks-a.yaml config view -o jsonpath='{.clusters[0].name}')" \
  --proxy-url=socks5://127.0.0.1:1080
export KUBECONFIG=~/.kube/eks-a.yaml
kubectl -n training get pods                    # 보이면 준비 끝
```

eks-b는 이름만 바꾼다(`devoops-prod-eks-b`, `~/.kube/eks-b.yaml`). 터널은 하나로 같이 쓴다.

### ① trainer 강제 종료

위 「EKS에 kubectl로 붙기」를 마친 터미널에서 한다. trainer 컨테이너는 PID 1이 `torchrun`이고 그 아래 `python … train.py`가 워커다.
PID 1은 컨테이너 안에서 `kill -9`가 먹지 않으므로 **워커를 죽인다** → `torchrun`이 실패로 끝나고 컨테이너가 `Error`로 끝난다.

```bash
# 대상 Pod (작업 · 세대 · 랭크가 같이 보인다)
kubectl -n training get pods -o wide -L devoops/job-id,devoops/generation,batch.kubernetes.io/job-completion-index
POD=<랭크 1 Pod>

# 1) 프로세스 목록 먼저. PID 1 = torchrun, cmdline에 train.py가 있는 다른 PID = 워커
kubectl -n training exec "$POD" -c trainer -- sh -c 'for p in /proc/[0-9]*; do printf "%s " "${p#/proc/}"; tr "\0" " " < "$p/cmdline"; echo; done'

# 2) 워커 강제 종료 (sh 내장 kill. 이미지에 /bin/kill이 없을 수 있다)
date '+%T'; kubectl -n training exec "$POD" -c trainer -- sh -c 'kill -9 <워커 PID>'
```

볼 것 (위에서부터 순서대로 나와야 한다. 수집 15초 · 룰 평가 15초 + 평가 지연 15초(`mimir.yaml`의 `ruler_evaluation_delay_duration`, 11/23까지는 기본값 1분이라 실측 89초) · 분류기 대기 30초라 **주입 뒤 1분 안에 `gpu.fault`**)

| # | 무엇 | 어디서 | 기대 |
|---|---|---|---|
| 1 | 컨테이너 종료 | `kube_pod_container_status_terminated_reason{cluster="eks-a", namespace="training", container="trainer"} == 1` | 그 Pod가 `reason="Error"` |
| 2 | 원인 알람 | Alertmanager | `FailoverPodExit`, 수신자 `classifier`, 라벨 `pod` · `node` · `reason` |
| 3 | 분류기 수신 | `classifier_alerts_total{outcome="deferred"}` | +1. 30초 뒤 `published` +1 |
| 4 | 발행 | Loki `{k8s_cluster_name="monitoring", service_name="pod"} \| kubernetes_container_name="classifier" \|= "event.published"` | `action` `restart_in_place` · `job_id` 채워짐. `dedup_key` 끝의 숫자 = 원본 신호 시각(epoch초) |
| 2-1 | 원인 알람(다른 길) | Alertmanager | Pod가 15초 안에 지워져 2가 안 울리면 `FailoverJobFailed`(라벨 `job_id` · `generation`, `node` 없음)가 실패 시각부터 3분 울린다. 둘 다 울려도 사건은 한 건 |
| 5 | 다른 랭크 | 1 · 4를 다시 본다 | 다른 랭크 Pod가 언제 · 어떻게 끝나는지 적는다(같이 `Error` → `gpu.fault` 한 건 더? 펜싱으로 지워짐 → `intended`?). 같은 세대에 `restart_in_place`가 두 번 나가면 컨트롤러가 한 번만 복구하는지 한송이와 확인 |
| 6 | 컨트롤러 안전망 | `sum by (reason) (recovery_hold_total)` | 늘지 않는다. `job.failed`만 받고 300초 안에 `gpu.fault`가 안 오면 컨트롤러가 HOLD한다(`unclassified_job_failure`, 이 이름이 지표 라벨로도 나오는지는 미확인 → 전체 증가로 본다) |
| 7 | 복구 | Grafana PostgreSQL `events`에서 그 `job_id`: `recovery.decided` → `job.submitted`(새 세대) → `job.resumed` · `train_current_step{job_id="…"}` 새 `generation` 증가 | 새 세대가 이어서 학습 |
| 8 | 덤: 진짜 Xid | Loki `{k8s_cluster_name="eks-a", service_name="kernel"} \|= "NVRM: Xid"` · `DCGM_FI_DEV_XID_ERRORS{cluster="eks-a"}` | 워커가 GPU를 쓰던 중이면 Xid 45가 날 수 있다. 나면 `FailoverXidDcgm`(`xid="45"`)이 울리고 분류기는 `ignored`. **로그 줄 원문을 측정 노트에 그대로 붙인다**(커널 로그 Xid 룰을 이 원문에 맞춰 쓴다) |

### ② 한송이 시나리오: Xid 79 → 48

**한송이가 요청할 때만 넣는다.** 받을 것: 작업 ID · 현재 세대 · EKS 이름 · 대상 노드 · 시각.
노드 이름이 실제여야 분류기가 Mimir에서 `job_id` · `collector_healthy` · `gpu_uuid`를 채운다(가짜 노드면 `hold`).
`source="dmesg"`로 보내고 `gpu_uuid`를 비우면 분류기가 dcgm-exporter 라벨에서 찾는다.

```bash
# 다른 터미널에 띄워 둔다 (모니터링 클러스터 kubeconfig. 분류기를 밖으로 열지 않는다)
kubectl --kubeconfig <모니터링 admin.conf> -n monitoring port-forward svc/classifier 18080:8080

CLUSTER=eks-a NODE=<한송이가 준 노드> XID=79 TAG="TEST NODE-004"   # 48은 XID=48 TAG="TEST NODE-005"
TS=$(date -u +%Y-%m-%dT%H:%M:%SZ); date '+%T'
curl -s -X POST localhost:18080/alerts -H 'Content-Type: application/json' -d "{\"alerts\":[{\"status\":\"firing\",
  \"labels\":{\"alertname\":\"ManualXidTest\",\"pipeline\":\"failover\",\"signal\":\"xid\",\"source\":\"dmesg\",\"cluster\":\"$CLUSTER\",\"node\":\"$NODE\",\"xid\":\"$XID\"},
  \"annotations\":{\"event_ts\":\"$TS\",\"log_line\":\"$TAG\"}}]}"
```

- 응답 `{"published":1}`이면 나갔다. Loki `event.published`에서 79 = `isolate_migrate`, 48 = `reset_then_migrate`, `job_id`가 채워졌는지 본다
- `hold`로 나가면: `job_id`가 없거나(그 노드에 작업이 없음 · 둘 이상) 수집이 비정상(`collector_healthy=false`: 그 클러스터 Agent · OTel 게이트웨이 · 그 노드 Fluent Bit 중 하나가 `up` 0)
- **45초 안에 같은 것을 다시 보내면 `duplicate`**(같은 사건). 다시 보내야 하면 1분 기다린다
- 79의 복구가 끝나면 한송이가 새 세대 · 새 노드 · 시각을 준다 → 그 노드로 48
- 시험 이벤트는 실제 `gpu.fault`에 남는다. 구분은 `raw.log_line`의 `TEST NODE-00x`
- **끝나면 port-forward를 끈다**. 남아 있으면 맥에서 `localhost:18080`으로 가는 요청이 전부 실제 분류기로 간다(11/24 kind 종단 검증 사고)

### ③ `dcgmi`로 Xid 주입 (GPU 고장, 룰부터 실제 경로)

dcgm-exporter Pod의 사이드카 엔진 캐시에 가짜 Xid를 써 넣는다. 드라이버 · GPU는 건드리지 않고 커널 로그에도 안 남는다(커널 로그 경로 룰 GPU-218은 이걸로 시험 못 함).
exporter는 진짜인 줄 알고 `DCGM_FI_DEV_XID_ERRORS`로 내보내고 → `FailoverXidDcgm` → 분류기 → **실제 복구(노드 격리 · 이전)**까지 간다. 한송이와 순서를 맞춘다. ②의 79를 이것으로 대신할지도 그때 정한다.

```bash
# 대상: 학습 Pod가 도는 GPU 노드의 dcgm-exporter Pod
kubectl -n training get pods -o wide -L devoops/job-id,devoops/generation
kubectl -n monitoring get pods -o wide -l app.kubernetes.io/name=dcgm-exporter
DCGM=<그 노드의 dcgm-exporter Pod>

# GPU ID 확인 (g4dn.xlarge는 GPU 1장 → 0)
kubectl -n monitoring exec "$DCGM" -c nv-hostengine -- dcgmi discovery -l

# 주입 (필드 230 = Xid)
date '+%T'; kubectl -n monitoring exec "$DCGM" -c nv-hostengine -- dcgmi test --inject --gpuid 0 -f 230 -v 79

# 엔진 캐시에 들어갔는지
kubectl -n monitoring exec "$DCGM" -c nv-hostengine -- dcgmi test --introspect --gpuid 0 -f 230
```

볼 것

| # | 무엇 | 어디서 | 기대 |
|---|---|---|---|
| 1 | 지표 | `DCGM_FI_DEV_XID_ERRORS{cluster="eks-a", node="<노드>"}` | 20초 안에 79 (exporter 5초 · scrape 15초) |
| 2 | 원인 알람 | Alertmanager | `FailoverXidDcgm`, `xid="79"` · `source="dcgm"` · `gpu_uuid`, 수신자 `classifier`. 1분만 울리고 꺼진다 |
| 3 | 발행 | Loki `event.published` | `category` `hw` · `action` `isolate_migrate` · `job_id` 채워짐(48이면 `reset_then_migrate`) |
| 4 | 묶기 | `classifier_alerts_total{outcome="absorbed"}` | 복구로 지워지는 같은 세대 학습 Pod의 종료가 따로 `restart_in_place`로 나가지 않는다 |
| 5 | 복구 | ①의 7번과 같다 | 새 세대가 다른 노드에서 이어서 학습. 원래 노드는 격리(해제는 한송이) |

**같은 Xid 연속(GPU-221)**: 위 주입을 5분 뒤 같은 번호로 한 번 더 한다. 실행 모드라 두 번 다 실제 복구가 나가므로 번호는 79보다 덜 파괴적인 13(`restart_in_place`)으로, 한송이와 시각을 맞춘다. 볼 것: 먼저 `DCGM_EXP_XID_ERRORS_COUNT`에 `window_size_in_ms="600000"`(창 10분)이 붙었는지 → 둘째 주입 뒤 그 GPU의 `xid="13"` 값이 1 → 2 → `FailoverXidDcgm`이 다시 울리고 `gpu.fault` 2건(event_ts가 약 5분 차이). 둘째는 컨트롤러가 반복으로 거절할 수 있다 — 사건이 2건이면 통과. 같은 값을 다시 주입해도 횟수가 느는지는 이때 처음 확인한다
**12/01 결과**: 5분 18초 간격 두 번 → 횟수 1 → 2, `gpu.fault` 2건(주입 → 발행 38.7초 · 35.6초, 원 신호 시각 차이 315초), 두 번 모두 같은 노드에서 재시작해 체크포인트부터 이어 갔다(발행 → 새 세대 첫 step 약 2분). 값은 `docs/measurements/2026-12-01-fault-injection.md` 4절

**끝나면 반드시 주입값을 지운다.** 값은 엔진이 재시작될 때까지 캐시에 남는다. 남겨 두면 번호 지표가 계속 그 값이라 대시보드가 헷갈리고, 진짜 Xid는 횟수 경로로만 잡힌다.

```bash
kubectl -n monitoring delete pod "$DCGM"     # DaemonSet이 새로 띄운다 → 엔진 캐시가 비워진다
# 확인: 그 노드의 DCGM_FI_DEV_XID_ERRORS가 사라진다(Xid가 없으면 시계열이 없다) · DCGM_FI_DEV_GPU_TEMP는 다시 나온다
```

### ④ 학습 중인 GPU 노드 종료 (11/30 첫 실행 — 통과)

학습 Pod가 있는 GPU 인스턴스를 종료한다. 관리형 노드그룹이 새 인스턴스를 띄운다(새 이름, 11/30에는 약 9분 뒤 Ready).
옮겨 갈 예비 노드가 비어 있고 Ready인지 먼저 본다(`kubectl get nodes -L devoops/node-role`). 되돌릴 수 없는 주입이다.

```bash
NODE=<학습 Pod가 있는 GPU 노드 이름, ip-…compute.internal>
ID=$(aws ec2 describe-instances --profile devoops --region us-east-2 \
  --filters "Name=private-dns-name,Values=$NODE" --query 'Reservations[].Instances[].InstanceId' --output text); echo $ID
date '+%T'; aws ec2 terminate-instances --instance-ids $ID --profile devoops --region us-east-2
```

기대: 약 1분 뒤 `FailoverGpuNodeLost`(NotReady 15초 또는 Node 삭제) → `gpu.fault`는 `infra` · `isolate_migrate` **1건** → 컨트롤러가 `RETRY_GROUP`(사유 `native_node_restart_unpinned`) → RelocationRequest `restartInPlace`에 `spec.nodes` 없음 → 새 세대(11/27 GPU-304 · 306: 노드 소실은 격리 · `moveToSpare`가 아니라 노드 고정 없는 재시작, `docs/fault-event.md` 3.1). 그 작업의 Pod 종료 · 작업 실패 신호는 따로 나가지 않고 그 사건의 `correlated`에 들어간다(GPU-220, `docs/classifier.md` 4절).
11/26 시험(고치기 전)에서는 작업 실패 신호가 먼저 `restart_in_place`로 나가 죽은 노드에 다시 제출됐다. 볼 것:

- `gpu.fault`가 1건인지, `correlated`가 채워졌는지, 마지막 Ready 샘플에서 발행까지 몇 초인지(고치기 전 약 100초)
- 분류기 로그 `exit.waiting_node_lost`(종료 신호가 노드 사건을 기다림)가 찍혔는지, `enrich.failed` `nodes_not_ready`(조회 시간 초과)가 없는지
- 컨트롤러 결정이 `RETRY_GROUP`인지(`QUARANTINE_AND_RETRY`가 아니어야 한다), RelocationRequest에 `spec.nodes`가 없는지(`kubectl -n training get relocationrequests.scheduling.devoops.site <RR> -o yaml`)
- 새 세대가 뜬 곳: 원래 클러스터의 예비 노드가 먼저여야 한다(예비가 모자라면 학습 노드, 자리가 없으면 다른 클러스터). 죽은 노드 이름에 다시 제출되지 않았는지

**11/30 결과**(eks-b, 2랭크 작업의 랭크 1 노드): 종료 61초 뒤 `gpu.fault` 1건(`infra` · `isolate_migrate` · `correlated` 1), 분류기 로그에 `exit.waiting_node_lost`가 찍혔고 `enrich.failed`는 없었다. 죽은 랭크만 예비 노드로 가고 살아 있던 랭크는 옛 노드에 남았으며, 마지막 승인 step부터 이어 갔다(발행 → step 진행 약 5분). 노드가 `Unknown`으로 남은 약 7분 동안 `FailoverGpuNodeLost`가 계속 울렸지만 사건은 다시 나가지 않았다. 재배치 요청의 `spec.nodes`는 보지 못했다(다음에 확인). 값과 타임라인은 `docs/measurements/2026-11-30-fault-injection.md` 2절.

### ⑤ 클러스터 전체 (아직 실행 전 — 절차 초안, 11/25. 김성모 R5와 같이, 12/08 예정)

`FailoverSiteDown`(사이트) 첫 실전 검증이다. 노드그룹이 새로 띄우지 못하게 막고 그 클러스터 인스턴스를 한 번에 종료한다(크기를 0으로 줄이면 노드를 차례로 비워서 갑작스러운 장애가 아니다).
**펜싱하지 않은 채로** 해야 알람이 울린다. 주입 방식은 김성모와 먼저 맞춘다.

```bash
C=devoops-prod-eks-a; R="--profile devoops --region us-east-2"
ASGS=$(for g in cpu gpu-training gpu-spare; do aws eks describe-nodegroup --cluster-name $C --nodegroup-name $C-$g $R \
  --query 'nodegroup.resources.autoScalingGroups[].name' --output text; done); echo $ASGS
for a in $ASGS; do aws autoscaling suspend-processes --auto-scaling-group-name $a --scaling-processes Launch $R; done
IDS=$(aws ec2 describe-instances $R --filters "Name=tag:EKSCluster,Values=$C" "Name=instance-state-name,Values=running" \
  --query 'Reservations[].Instances[].InstanceId' --output text); echo $IDS
date '+%T'; aws ec2 terminate-instances --instance-ids $IDS $R
# 끝나면: for a in $ASGS; do aws autoscaling resume-processes --auto-scaling-group-name $a --scaling-processes Launch $R; done → 노드 Ready 뒤 on-check --unfence
```

기대: 2 ~ 3분 뒤 `FailoverSiteDown` → 작업마다 `site` · `fence_evacuate` → 다른 EKS에서 재개. 15분 뒤 `Held`가 되면 아래 「Held 풀 때」(런북 21절).

### ⑥ OOM 두 가지 (12/01 첫 실행 — GPU는 통과, 컨테이너는 두 번 중 한 번, GPU-222)

**12/01 결과**: GPU OOM = 제출 화면 `batch_size_per_gpu` 64 → `CUDA out of memory` 줄 → `refuse` → REJECTED(죽음 → 발행 31초). 컨테이너 OOM = 호스트 메모리 15GiB를 잡는 `train.py`(개인 lab `fault-injection/oom-container/`) → 1회는 `OOMKilled`를 보고 `refuse`, **2회는 죽은 Pod가 먼저 지워져 `FailoverJobFailed`로만 잡혔고 `restart_in_place`(`node` 없음)로 나가 재시작이 시작됐다**(아래 「둘 다 볼 것」의 그 경우). 커널 로그의 `Memory cgroup out of memory` 줄은 두 번 모두 Loki에 왔다. **같은 날 고침**: 작업 실패를 판정할 때 그 Pod의 UID가 든 커널 로그 `oom-kill` 줄을 찾아 `refuse`로 낸다(GPU-222). 18:17 재주입 3회: 전부 `refuse` 1건씩, 그중 1회가 작업 실패 알람으로만 잡힌 경우였다(측정 노트 8절). 값은 `docs/measurements/2026-12-01-fault-injection.md` 2절.

분류기는 메모리 부족을 일반 Pod 종료와 구분해 바로 `refuse`로 낸다(GPU-222, 한송이 POD-003 · 004): 종료 사유 `OOMKilled` 또는 trainer 로그의 `CUDA out of memory`, 죽은 Pod가 지워져 사유를 못 봤으면 그 Pod의 커널 로그 `oom-kill` 줄.
그런데 실제 줄이 Loki에 한 건도 없어(11/26, 최근 7일) 찾는 글자는 PyTorch 표준 문구에 맞춘 값이다 → **로그 원문을 얻고 판정이 맞는지 보는 것**이 목적이다.
기대: `gpu.fault`에 `suggested_action: refuse`가 나가고 컨트롤러가 재시도 없이 `REJECTED`로 닫는다(새 세대가 뜨지 않는다). `restart_in_place`로 나가 새 세대가 뜨면 판정이 빗나간 것이니 작업을 취소하고 원문을 적어 온다.
작업을 내는 방법(배치 크기 · 메모리 한도를 어디서 바꾸는지)은 노찬경과 먼저 확인한다.

| 주입 | 방법 | 적어 올 것 |
|---|---|---|
| GPU OOM | 배치 크기를 T4 16GB에 안 들어가게 키워 제출 | trainer 로그의 `out of memory` 줄 원문(Loki `{k8s_namespace_name="training", k8s_container_name="trainer"} \|~ "(?i)out of memory"`) · `FailoverPodExit`의 `reason`(`Error`일 것) · 사건이 `refuse`이고 `raw.log_line`이 그 줄인지 |
| 컨테이너 OOM | trainer 메모리 한도를 낮춰 제출 | `FailoverPodExit`의 `reason`(`OOMKilled`일 것 — 아니면 `refuse`가 안 나간다) · 사건이 `refuse`인지 · trainer 로그에 남는 줄(`exitcode: -9`뿐인지) · 노드 커널 로그에 `out of memory` 줄이 Loki로 오는지(`{k8s_cluster_name="eks-a", service_name="kernel"} \|~ "(?i)out of memory"`) |
| 노드 전체 메모리 부족 (미실행, 12/14 추가) | 방법 미정: 학습이 한도(14Gi) 안에서 쓰는데 노드(Pod에 줄 수 있는 메모리 14.76Gi)가 먼저 바닥나게 해야 한다 | 노드 커널 로그의 `oom-kill:constraint=CONSTRAINT_NONE` 줄 원문과 거기에 그 Pod의 UID가 있는지 · `FailoverPodExit`의 `reason` · 사건이 `infra` · `restart_in_place`인지(`refuse`면 줄을 못 찾은 것이다) |

둘 다 볼 것: 죽은 Pod가 15초 안에 지워져 `FailoverJobFailed`로만 잡히는지(그러면 종료 사유가 사건에 없다 → 컨테이너 OOM은 `restart_in_place`로 나가고, GPU OOM은 로그로 찾아 `refuse`).

### ⑦ 스트래글러 — GPU 클럭 제한 (12/01 첫 실행 — 통과, GPU-296)

한 노드의 GPU 클럭을 낮춰 그 랭크만 느리게 만든다. 목적은 둘이다: `FailoverStraggler` → 사건의 `straggler_evidence`가 실제 값으로 맞게 나오는지, 그리고 **판정 숫자(3분 지속 · 이전 비용 300초 · 안전 계수 2)를 실측으로 다시 정할 재료**를 얻는 것.
크게 느려지면 지금 숫자로도 「옮겨라」(`evacuate_preemptive`)가 나온다(12/01: 6배 느려지자 그렇게 나갔다). 조금만 느려지면 손해가 30분에 못 미쳐 `hold`다.

준비
- **랭크 3개 이상인 작업**으로 한다. 랭크가 2개면 중앙값이 두 값의 평균이라 3배 넘게 느려야 1.5를 넘는다
- 남은 학습이 15분 이상인 시점에 시작한다(알람까지 3분)
- **워밍업이 끝나고 정상 구간이 6분 이상 지난 뒤에 건다.** 분류기는 느려지기 1분 전의 정상 구간 5분 평균으로 이득을 계산한다. 그 기록이 없으면 `straggler.gain_unknown` → `hold`다(12/02 step 118에 걸어서 그랬다). 같은 작업에 다시 걸 때는 해제 뒤 7분 이상
- 한송이에게 시각을 알린다. **컨트롤러 2.19.0(12/01)부터 실행 모드면 자동 이전이 켜져 있다**(옛 설정 `straggler_auto_migration_enabled: false`는 무시된다) → `evacuate_preemptive` 사건이 조건(옮길 자리 · 작업당 1회 등)을 통과하면 실제로 예비 노드로 옮긴다. 그 전 버전은 HOLD로만 기록했다

```bash
# 대상: 학습 Pod가 도는 GPU 노드 하나. 그 노드에 시험 Pod를 올려 그 안에서 nvidia-smi를 쓴다
kubectl -n training get pods -o wide -L devoops/job-id,devoops/generation
NODE=<느리게 만들 랭크의 노드>
sed "s/NODE_NAME/$NODE/" deploy/eks/fault-injection/gpu-clock-pod.yaml | kubectl apply -f -
kubectl -n monitoring wait --for=condition=Ready pod/gpu-clock --timeout=60s

# 지금 클럭과 낮출 수 있는 범위 확인 (T4)
kubectl -n monitoring exec gpu-clock -- nvidia-smi --query-gpu=clocks.gr,clocks.max.gr --format=csv

# 제한 (최저 ~ 최저로 고정). T0 = 이 시각
date '+%T'; kubectl -n monitoring exec gpu-clock -- nvidia-smi -lgc 300,300
```

- dcgm-exporter Pod의 `nv-hostengine` 컨테이너에서는 조회만 되고 제한은 `permission to change clocks`로 거부된다(capabilities를 전부 뺀 컨테이너). EKS 노드는 SSM에도 등록돼 있지 않다 → 시험 Pod(`SYS_ADMIN`만 더함)를 쓴다(12/01)
- 클럭을 최저로 해도 비율이 1.5를 못 넘으면 그 값을 적어 온다(임계 재검토 재료)

볼 것

| # | 무엇 | 어디서 | 기대 |
|---|---|---|---|
| 1 | 비율 | 「학습 작업」 대시보드 스트래글러 비율 그래프 | 그 랭크만 1.5 위로. 프로파일 주기만큼 늦게 오른다 |
| 2 | step 시간 | 같은 대시보드 step 시간 | 작업 전체가 같이 느려진다(느린 값 · 직전 값을 적어 둔다) |
| 3 | 원인 알람 | Alertmanager | 1.5를 넘은 지 3분 뒤 `FailoverStraggler`, `signal="straggler"` · `node` · `job_id` · `generation` · `rank`, annotation `event_ts`(느려진 시각) · `ratio`. 수신자 `classifier`. **느린 동안 계속 떠 있다** |
| 4 | 발행 | Loki `event.published` | `category` `straggler` · `action` `hold`(또는 `evacuate_preemptive`) 1건. 1분마다 다시 오는 알람은 `classifier_alerts_total{outcome="duplicate"}`만 오른다. `evacuate_preemptive`를 낸 뒤에도 계속 느리면 10 · 20분 뒤 사건이 한 건씩 더 나간다(분류기 로그 `straggler.again`, 12/03 GPU-296) |
| 5 | 증거 | `gpu.fault` 사건 | `straggler_evidence.duration_seconds` ≥ 180 · `cause_node` = `node` · `estimated_gain_seconds` = 남은 스텝 × (2번의 두 값 차이) − 300에 가까운가. 증거가 없으면 대장 Pod 로그의 `straggler.gain_unknown` |
| 6 | 컨트롤러 | #alerts-gpu `RecoveryHold` · 새 세대 Pod | 2.19.0부터: `evacuate_preemptive`면 예비 노드로 이전(새 세대), 조건 미달 · 자리 없음 · `hold` 사건이면 HOLD 1건이고 학습은 그대로 돈다. 12/01 17:10 실제 이전 확인(발행 → 재개 약 1분 55초, 측정 노트 7절) |

적어 올 것(숫자 재검토용): 느려지기 전 · 후 step 시간, 비율, 알람까지 걸린 시간, 클럭을 풀면 비율이 몇 초 만에 돌아오는지. 실제 이전 시간(이전 비용 C)은 ① · ④의 「주입 → 재개」 값으로 본다.

**끝나면 반드시 클럭 제한을 푼다.** 인스턴스가 살아 있는 동안 남는다.

```bash
kubectl -n monitoring exec gpu-clock -- nvidia-smi -rgc
# 확인: 비율이 1.0 근처로 돌아오고 FailoverStraggler가 꺼진다
kubectl -n monitoring delete pod gpu-clock      # Pod도 끝날 때 -rgc를 하지만(강제 삭제는 예외) 해제 시각을 적으려면 손으로 먼저 푼다
```

**12/01 결과**(랭크 3개, 랭크 2를 제한): 계산 시간 1.37 → 6.82초 · 비율 5.9(33초 안), 알람은 10분 42초 · 발행은 10분 56초 뒤, `evacuate_preemptive` 1건 → 컨트롤러 2.18.2는 HOLD(`straggler_auto_migration_disabled`) + Slack. 학습은 안 끊겼다. 해제 60초 뒤 비율 1.0, 82초 뒤 알람이 꺼졌다. 값은 `docs/measurements/2026-12-01-fault-injection.md` 3절.

### ⑧ 실제 Xid 내기 — 커널 로그 경로 확인 (11/30 첫 실행 — 통과, GPU-218)

③의 `dcgmi` 주입은 커널 로그를 안 남겨 커널 로그 경로 룰(`FailoverXidKernel`, `deploy/monitoring-cluster/storage/loki/rules/xid.yml`)을 시험하지 못한다. 이 Pod는 GPU에서 범위 밖 인덱스를 읽어 드라이버가 **진짜 Xid**(T4에서 43)를 보고하게 한다. 하드웨어는 안 건드리고, 죽는 것은 시험 프로세스뿐이다.
두 경로가 다 울리고 분류기까지 간다(43 = `restart_in_place`). 세 가지로 할 수 있다.

- **빈 노드에서(Pod)**: GPU를 1장 요청하므로 학습이 안 도는 GPU 노드에서 한다. 작업이 없어 사건의 `job_id`가 비고, **컨트롤러가 HOLD + `RecoveryHold` Slack을 낸다**(미리 알린다). 감지 경로만 본다
- **학습 중인 GPU에서(exec)**: 학습 Pod의 trainer 컨테이너 안에서 같은 코드를 돌린다. 사건에 작업 · 세대가 실려 **실제로 재시작된다**(작업당 복구 3회 중 1회를 쓴다). 복구까지 본다. **12/10부터 개인 권한(조회 · 주입 역할)으로는 학습 Pod `exec`가 안 된다** → 아래 방법을 쓴다
- **학습 코드에 장치를 넣어서(`train.py`, 12/14)**: `exec` 없이 같은 결과를 낸다. 정상 `train.py`의 `loss_fn`에 「세대 1 · 랭크 1 · N번째 step에서 한 번」만 범위 밖 인덱스를 읽게 해서 투입기 `--train-py`로 제출한다. 터지기 전에는 체크포인트까지 정상으로 저장하고, 재시작한 세대에서는 장치가 꺼져 끝까지 돈다. 조건을 빼면 안 되는 이유: 횟수만 세면 재시작한 세대도 같은 자리에서 죽어 3회 뒤 HOLD로 끝나고, 랭크를 안 가리면 Xid가 노드마다 나서 사건이 여러 건이 된다

```bash
NODE=<학습 Pod가 없는 GPU 노드>
date '+%T'; sed "s/NODE_NAME/$NODE/" deploy/eks/fault-injection/xid-pod.yaml | kubectl apply -f -
kubectl -n monitoring logs -f xid-test          # `inject` 줄의 시각(UTC) = 주입 시각. 이미지가 없던 노드면 받는 데 몇 분 걸린다
kubectl -n monitoring delete pod xid-test       # 끝나면 지운다

# 학습 중인 GPU에서: 그 Pod의 trainer 컨테이너에서 직접. Xid 줄 시각 = T0
kubectl -n training exec <학습 Pod> -c trainer -- python -u -c '
import torch
torch.zeros(1, device="cuda")
torch.zeros(4, device="cuda")[torch.tensor([10], device="cuda")]; torch.cuda.synchronize()'
```

학습 코드에 넣는 장치(모델 묶음의 `code/train.py`에서 `loss_fn`만 바꾼다. `GENERATION` · `JOB_COMPLETION_INDEX`는 trainer 컨테이너의 환경 변수다):

```python
XID_AT = int(os.environ.get("XID_AT", "250"))      # 체크포인트가 100 step마다면 250 = step 200이 승인된 뒤
XID_ON = os.environ.get("GENERATION") == "1" and os.environ.get("JOB_COMPLETION_INDEX", os.environ.get("RANK")) == "1"
_calls = 0

def loss_fn(model, batch):
    global _calls
    _calls += 1
    if XID_ON and _calls == XID_AT:
        import torch
        print(f"xid43 inject at call {_calls}", flush=True)      # 이 줄의 시각 = T0 (커널 Xid 줄과 같은 초)
        torch.zeros(4, device=batch.device)[torch.tensor([10], device=batch.device)]
        torch.cuda.synchronize()
    return model(input_ids=batch, labels=batch).loss
```

```bash
# master1에서: 모델 묶음 · 데이터 · 고친 train.py를 올려 두고 제출한다(끝나면 폴더를 지운다)
python3 submit.py one.csv --model-dir <폴더>/model --data <폴더>/data/wikitext-2-train.jsonl --train-py <폴더>/train-xid43.py --exp-id <실험> --no-kafka --no-wait
```

볼 것

| # | 무엇 | 어디서 | 기대 |
|---|---|---|---|
| 1 | **원문** | Loki `{k8s_cluster_name="eks-a", service_name="kernel"} \|= "NVRM"` | `NVRM: Xid (PCI:…): 43, pid=…` 줄. **원문 그대로 측정 노트에 보관**(몇 줄이 몇 초 사이에 찍히는지도) |
| 2 | 룰 형식 | 1번 줄과 `xid.yml`의 정규식 | 줄이 `NVRM: Xid (PCI:주소): 번호`로 시작한다. 다르면 정규식 · `scripts/loki-rules-e2e.sh`의 합성 줄 · `classifier/classifier/normalize.py`의 Xid 패턴을 원문에 맞춘다. 같으면 정규식을 줄 맨 앞(`^`)에 고정한다 |
| 3 | 커널 로그 알람 | Alertmanager | `FailoverXidKernel`, `source="dmesg"` · `xid` · `node`, annotation `event_ts` · `log_line`. 2분 울린다. 줄이 여러 개면 알람도 그만큼(몇 개인지 적는다 — 묶을지 결정의 근거) |
| 4 | dcgm 알람 | Alertmanager | `FailoverXidDcgm`, 같은 `xid` · `node` |
| 5 | 한 건으로 묶임 | `gpu.fault` · 분류기 로그(`kubectl logs`) | 사건 1건, 나머지는 `duplicate`. 2건이면 두 경로의 `event_ts` 차이가 45초를 넘었는지 본다 |
| 6 | 어느 경로가 빨랐나 | 두 알람의 시작 시각 − Pod 로그 `inject` 시각 | 커널 로그 쪽이 먼저일 것(평가 15초). 값을 측정 노트에 |

**11/30 결과**(eks-a, 빈 노드 1회 + 학습 중 1회): `METHOD=mmu`는 Xid가 나지 않았고(PyTorch가 주소를 거부) `assert`가 **Xid 43**을 냈다 → 기본값을 `assert`로 바꿨다.
줄은 `NVRM: Xid (PCI:0000:00:1e): 43, pid=…, name=python, channel 0x…`로 룰의 정규식과 맞는다(줄 맨 앞 고정은 아직 안 했다). Xid 1번에 NVRM 줄 3개 · Xid 줄 1개 · 알람 1개.
`FailoverXidKernel`이 Xid 줄 11초 뒤 발화해 `gpu.fault`가 나갔고(빈 노드 11.2초 · 학습 중 7.6초), 약 8초 뒤에 온 `FailoverXidDcgm`은 `duplicate`로 걸러져 사건은 1건이다.
학습 중인 GPU에서는 `restart_in_place` → 세대 +1 → 승인 step부터 재개했다(Xid → 복구 완료 판정 약 2분 13초). 값과 원문은 `docs/measurements/2026-11-30-fault-injection.md` 8절.
**12/14 결과**(`train.py` 장치, eks-a 2랭크): Xid 줄 15초 뒤 `gpu.fault` 1건(`app` · `restart_in_place`). 사용자 코드 오류 `refuse` 판정(GPU-356)과 모델 조치(GPU-191)가 들어간 뒤 첫 실행인데 Xid 경로가 이겼고, 뒤따른 Pod 종료 · 작업 실패 · dcgm 알람은 그 사건에 묶였다. 세대 2 첫 step은 245초 — 재시작 사이 다른 작업이 원래 노드를 가져가 한 랭크가 예비 노드로 간 값이라 제자리 재시작 값으로 쓰지 않는다. `docs/measurements/2026-12-14-stall-query-load-xid43.md` 5절.

### ⑨ 스팟 회수 예고 (FIS 주입은 안 함 — 12/01 실제 회수로 확인, GPU-219 완료)

**12/01 결과**: 주입 전에 실제 스팟 회수가 학습 중인 노드에서 일어났다. 예고 → `gpu.fault`(`source: spot` · `evacuate_preemptive`) 24 ~ 37초, 컨트롤러 `moveToSpare` → 새 세대 재개(사건 → `job.resumed` 약 3분 29초), 뒤따른 종료 사건은 중복 복구를 만들지 않았다. 값은 `docs/measurements/2026-12-01-spot-reclaim.md` 6절. 아래 FIS 절차는 실행한 적이 없다(다시 볼 일이 생기면 쓴다).

스팟 인스턴스에 회수 예고(2분 전)를 보내 `FailoverSpotNotice` → 분류기 → `gpu.fault`(`source: spot`, `evacuate_preemptive`)가 2분 안에 나가는지 본다. 2분 뒤 **그 노드는 실제로 종료된다**(노드그룹이 새 노드를 채운다). 복구 컨트롤러는 그 작업을 예비 노드로 옮긴다(`moveToSpare`).

먼저(주입 없이 되는 것): exporter가 GPU 노드마다 떠서 IMDS를 읽는지 본다. `spot_notice_imds_ok{cluster="eks-a"}`가 GPU 노드 수만큼 1이어야 한다. 0이면 Pod에서 IMDS가 안 닿는 것이다(런치 템플릿 hop limit) → `kubectl -n monitoring logs ds/spot-notice-exporter`.

켜기(한송이에게 `source=spot` 사건을 받는 모양을 확인한 뒤)

1. `deploy/monitoring-cluster/values/alertmanager.yaml` 분류기 라우트의 `signal` 목록에 `spot` 추가 → main 머지 → Alertmanager `/api/v2/status`의 설정에서 라우트 확인
2. Gitops `monitoring/onprem/classifier/kustomization.yaml`의 `ENABLED_SIGNALS`에 `spot` 추가

주입: AWS FIS 액션 `aws:ec2:send-spot-instance-interruptions`(ADR-33)를 학습 Pod가 도는 GPU 노드의 인스턴스에, 예고 시간 2분으로. 시작한 시각을 적는다(T0). FIS는 주입 즉시 rebalance 권고도 보낸다.

FIS 실행 역할은 IaC가 만든다(`terraform/live/base/fis.tf`, 설명 `terraform/docs/FIS-SPOT.md`, 11/30 생성 확인): `arn:aws:iam::947027666399:role/devoops-prod-fis-spot-interruptions`. 실험은 사람 권한이 아니라 이 역할로 돈다.
이 역할은 **태그가 맞는 스팟 인스턴스에만** 예고를 보낼 수 있다: `Project=devoops` · `Environment=prod` · `EKSCluster=devoops-prod-eks-(a|b|c)` · `NodeRole=training|spare`. 대상 인스턴스에 이 태그가 붙어 있는지 주입 전에 본다(아래 두 번째 명령). 아래 명령은 **실행 전이라 미검증**이다.

```bash
NODE=<학습 Pod가 있는 GPU 노드 이름>
ID=$(aws ec2 describe-instances --profile devoops --region us-east-2 \
  --filters "Name=private-dns-name,Values=$NODE" --query 'Reservations[].Instances[].InstanceId' --output text); echo $ID
aws ec2 describe-instances --profile devoops --region us-east-2 --instance-ids $ID \
  --query 'Reservations[].Instances[].[InstanceLifecycle, Tags[?Key==`Project`||Key==`Environment`||Key==`EKSCluster`||Key==`NodeRole`]]' --output json   # spot + 태그 4개
cat > /tmp/spot-fis.json <<JSON
{"description":"GPU-219 spot notice","roleArn":"arn:aws:iam::947027666399:role/devoops-prod-fis-spot-interruptions","stopConditions":[{"source":"none"}],
 "targets":{"spot":{"resourceType":"aws:ec2:spot-instance","resourceArns":["arn:aws:ec2:us-east-2:947027666399:instance/$ID"],"selectionMode":"ALL"}},
 "actions":{"interrupt":{"actionId":"aws:ec2:send-spot-instance-interruptions","parameters":{"durationBeforeInterruption":"PT2M"},"targets":{"SpotInstances":"spot"}}}}
JSON
TPL=$(aws fis create-experiment-template --cli-input-json file:///tmp/spot-fis.json --profile devoops --region us-east-2 --query experimentTemplate.id --output text)
date '+%T'; aws fis start-experiment --experiment-template-id $TPL --profile devoops --region us-east-2
aws fis delete-experiment-template --id $TPL --profile devoops --region us-east-2   # 끝난 뒤
```

볼 것

| # | 무엇 | 어디서 | 기대 |
|---|---|---|---|
| 1 | 예고 지표 | `spot_interruption_notice_timestamp_seconds{cluster="eks-a"}` | 그 노드에 시계열 하나, 값 = 예고를 처음 본 시각. `spot_interruption_scheduled_timestamp_seconds` − 값 ≈ 120 |
| 2 | 알람 | Alertmanager | `FailoverSpotNotice`, `signal="spot"` · `node`, annotation `event_ts`. 노드가 종료되면 꺼진다 |
| 3 | 사건 | `gpu.fault` | `source: spot` · `category: infra` · `suggested_action: evacuate_preemptive` 1건, `job_id` · `generation` 채워짐 |
| 4 | 시간 | `gpu.fault` 발행 시각 − T0 | 2분 안(예상 최대 약 50초: 조회 5 + 수집 15 + 룰 15 + 평가 지연 15). 값을 측정 노트에 |
| 5 | 중복 | `gpu.fault` · 분류기 로그(`kubectl logs`) | 같은 작업에 사건이 더 안 나간다: 노드가 종료된 뒤의 `FailoverGpuNodeLost`, EKS가 노드를 비우며 죽은 Pod의 `FailoverPodExit` · `FailoverJobFailed` |
| 6 | 순서 | 학습 Pod 종료 시각 vs 알람 시작 시각 | EKS가 rebalance 권고만으로 노드를 먼저 비우는지. 먼저 비우면 예고 알람보다 Pod 종료가 앞선다 → 적어 둔다 |
| 7 | 재조정 권고 지표 | `spot_rebalance_recommendation_timestamp_seconds{cluster="eks-a"}` | 주입한 노드에 값이 뜨는지(FIS는 권고도 같이 보낸다). 값 = AWS가 권고를 낸 시각 |

주입 직후 주입 시각을 `kind` `spot`으로 기록한다(아래 「시각 기록표」).

### ⑩ ~ ⑫ 공통 — 분류기 모델 학습용 주입 (11/30 첫 실행, GPU-191)

ADR-45의 모델은 Xid 없이 죽은 학습 Pod의 원인(`app` · `infra` · `network`)을 로그 줄로 가른다. `infra` · `network` 줄이 한 건도 없어 직접 만든다.
목적은 복구 시험이 아니라 **「무슨 줄이 남는가」 · 「Pod가 죽기는 하는가」를 보는 것**이다. 아래 「예상」은 코드를 읽고 적은 것이고, 절마다 **11/30 결과**(각 1회)를 붙였다. 값과 줄 비교는 `docs/measurements/2026-11-30-fault-injection.md`.
주입마다 작업을 따로 쓴다(작업당 자동 복구는 3회까지). 기다리는 시간이 겹치게 다음 작업을 미리 하나 띄워 둔다.
순서는 ⑫ → ⑩(버리기) → ⑩(끊기) → ⑪(되돌리기 쉬운 것부터, 작업 하나를 버리는 ⑪은 마지막). 하기 전 확인(컨트롤러 모드 · 소비 지연 0)과 주입 시각 기록은 다른 주입과 같다.

주입마다 끝난 뒤 그 작업 · 세대의 줄을 뽑아 측정 노트에 원문으로 남긴다(컨테이너 셋 다: `trainer` · `ckpt-sidecar` · `ckpt-init`).

```
{k8s_cluster_name="eks-a", k8s_namespace_name="training", k8s_pod_name=~"job-<job_id>-.*"}
```

판정(주입마다): ①(강제 종료)의 줄과 **다른 줄이 있는가** · **trainer가 죽는가**. 줄이 아니라 종료 사유(`Evicted`)나 멈춤(`TrainingStalled`)으로만 드러나면 모델이 아니라 룰 · 기존 알람 몫이다 → `docs/classifier-dataset.md` 3절 표를 실측으로 고친다.

### ⑩ 랭크 사이 통신 차단

한 랭크가 도는 노드에서 그 랭크와 다른 랭크 사이의 TCP를 막는다. 두 가지를 **따로** 한다: 조용히 버리기(`DROP`)와 끊기(`REJECT`, 상대에게 RST).
예상: 버리면 죽지 않고 멈춘다(NCCL에 소켓 타임아웃 설정이 없다) → `TrainingStalled`. 끊으면 ①과 같은 `NCCL error: remote process exited or there was a network error`가 찍힐 수 있다.

```bash
kubectl -n training get pods -o wide -L batch.kubernetes.io/job-completion-index     # 랭크 · Pod IP · 노드
NODE=<랭크 1의 노드>; A=<랭크 1 Pod IP>; B=<랭크 0 Pod IP>
sed "s/NODE_NAME/$NODE/" deploy/eks/fault-injection/net-block-pod.yaml | kubectl apply -f -
X() { kubectl -n monitoring exec net-block -- iptables "$@"; }

X -S GPU191                           # Pod가 뜨면서 만든 빈 체인이 보여야 한다 (`-N GPU191` 한 줄)

# 주입 (버리기). 끊기는 끝의 `-j DROP`을 `-j REJECT --reject-with tcp-reset`으로
date '+%T'
X -A GPU191 -s $A -d $B -p tcp -j DROP
X -A GPU191 -s $B -d $A -p tcp -j DROP
X -L GPU191 -v -n                     # 패킷 수가 늘어야 한다. 0에서 안 늘면 통신이 이 체인을 안 타는 것 → 멈추고 되돌린다

# 되돌리기: 체인을 비운다. Pod를 지우면 체인째 사라진다(강제 삭제 --force는 쓰지 않는다 — 치우는 단계를 건너뛴다)
X -F GPU191
kubectl -n monitoring delete pod net-block
# 강제 삭제 · 노드 문제로 못 치웠을 것 같으면: 그 노드에 Pod를 다시 올렸다 지운다(뜰 때 남은 것부터 치운다)
```

| # | 무엇 | 어디서 | 예상 |
|---|---|---|---|
| 1 | 막혔나 | 위 패킷 수 · `train_current_step{job_id="…"}` | 패킷 수 증가, step이 멈춘다 |
| 2 | trainer가 죽나 · 몇 초 뒤 | `kube_pod_container_status_terminated_reason{namespace="training", container="trainer"}` | 버리기: 안 죽을 수 있다(약 7분 뒤 `TrainingStalled`). 끊기: 곧 `Error` |
| 3 | 남는 줄 | 위 Loki 조회 | NCCL 오류 줄 원문. ①의 줄과 글자 단위로 비교한다 |
| 4 | 사건 | `gpu.fault` | 죽으면 `FailoverPodExit` → `app` / `restart_in_place`(지금 룰). 새 세대도 규칙이 남아 있는 동안은 같은 노드에서 다시 막힌다 → 줄을 본 뒤 바로 되돌린다 |

**11/30 결과**: 체인은 통신 경로에 있다(패킷 수가 늘었다). 둘 다 step이 바로 멈추고 **Pod는 한참 뒤에 죽는다.**
버리기 = 10분 뒤 `Watchdog caught collective operation timeout`(PyTorch의 통신 대기 한도 600초) → 5분 뒤 `exitcode: -6` → 주입 15분 45초 뒤 `gpu.fault`. 그 전에 울리는 것은 `TrainingStalled`(약 12분)뿐이다.
끊기 = 2초 뒤 `ncclRemoteError … Connection closed by remote peer` → 5분 뒤 `exitcode: -6` → 주입 5분 41초 뒤 `gpu.fault`. 이 줄은 강제 종료(①)에서도 나온다.
**11/30 오후 재시험**(trainer에서 코어 덤프를 끈 뒤): 「taking the entire process down」 뒤 5분 기다리던 것이 없어졌다. 끊기 = 주입 47.9초 · 39.9초 뒤 `gpu.fault`(2회), 버리기 = 10분 41초 뒤(남은 10분은 PyTorch의 타임아웃). 버리기는 두 랭크가 같은 초에 죽어 사건이 2건 나갔다(Pod마다 1건, 컨트롤러는 세대를 한 번만 올림).
**12/08부터 볼 것(GPU-284)**: 사람용 `TrainingStalled`는 10분 → 5분으로 줄어 멈춘 뒤 약 7분에 운다(위 11/30 결과의 「약 12분」은 그 전 값). 버리기는 step이 멈춘 지 90초(주입 뒤 약 1분 40초)에 `FailoverTrainingStalled`가 먼저 울린다. 분류기 `ENABLED_SIGNALS`에 `stall`이 없으면 분류기 로그에 `signal.disabled`만 남고 위 10분 경로 그대로다. `stall`을 넣은 뒤에는 그 시점에 `gpu.fault`(`source: pod` · `restart_in_place`, `dedup_key` 코드 `stall`)가 나가 컨트롤러가 살아 있는 작업을 내리고 다시 띄워야 한다 — 실제 확인 전이다. 주입을 건 채로 두면 새 세대도 같은 노드에서 다시 멈추므로, 사건이 나간 것을 보면 주입을 푼다.
「taking the entire process down」 뒤의 5분은 노드의 코어 덤프 수집이 시간 제한(5분)에 걸릴 때까지 프로세스를 붙잡는 것이다 → **오류 줄을 봤으면 되돌리고 5분을 기다린다**(되돌려도 빨라지지 않는다). 새 세대는 Pod IP가 바뀌어 남은 규칙에 걸리지 않았다.

### ⑩-2 랭크 사이 통신 품질 낮추기 — 부분 손실 · 지연 (12/03 첫 실행, GPU-191)

**12/03 결과(EKS, 각 1회, `docs/measurements/2026-12-03-network-degrade-node-load.md`)**: 두 명령 모두 EKS GPU 노드에서 그대로 걸린다(장치 이름은 `eni…`).
(가) 손실 30% = step이 바로 멈추고 10분 뒤 ⑩ 버리기와 **같은 줄**(`Watchdog caught collective operation timeout` → `exitcode: -6`), 주입 10분 39초 뒤 `gpu.fault`(`app` · `restart_in_place`).
(나) 지연 100ms + 손실 10% = 안 죽는다. **한 step에 11분**, 오류 줄 0줄, 12/03에는 울리는 알람이 없었다(`TrainingStalled`는 10분 직전에 step이 하나 올라가 꺼진다. 그 뒤 추가한 `TrainingSlow`가 주입 약 12분 뒤에 운다 — 12/04 같은 주입에서 T0 + 약 11분 24초에 울리는 것을 확인, `docs/measurements/2026-12-04-straggler-again-trainingslow-cpu-node.md` 2절) → 걸어 둔 채로 두지 말고 10분쯤 보고 푼다.
새 줄은 얻지 못했다. 손실률을 낮춘 변형은 안 해 봤다.

⑩은 통신을 전부 막는다. 여기는 **일부만 버리거나 늦춘다** — 죽지는 않고 느려지거나, 한참 뒤 다른 오류 줄로 죽는지를 본다. 목적은 ⑩과 **다른 줄**이 남는지다(ADR-45: 같은 주입을 되풀이하지 않고 방식을 바꾼다. 여기서 나온 줄은 학습에 넣지 않고 평가에만 쓴다).
⑩의 Pod(`net-block-pod.yaml`)를 그대로 쓴다. `A` · `B` · `X()`는 ⑩과 같다.

```bash
# (가) 부분 손실: ⑩의 규칙에 확률을 붙인다. 양쪽 방향 30%씩이면 왕복은 약 절반이 실패한다
date '+%T'
X -A GPU191 -s $A -d $B -p tcp -m statistic --mode random --probability 0.3 -j DROP
X -A GPU191 -s $B -d $A -p tcp -m statistic --mode random --probability 0.3 -j DROP
X -L GPU191 -v -n                     # 패킷 수가 늘어야 한다
X -F GPU191                           # 되돌리기

# (나) 지연 + 손실: 그 노드에서 랭크 Pod로 들어가는 장치에 건다 (그 Pod가 받는 방향만 늦어진다)
T() { kubectl -n monitoring exec net-block -- "$@"; }
DEV=$(T ip route get $A | grep -o 'dev [^ ]*' | cut -d' ' -f2); echo $DEV     # kind는 veth…, EKS(VPC CNI)는 eni…
date '+%T'
T tc qdisc add dev $DEV root netem delay 100ms loss 10%
T tc qdisc show dev $DEV              # netem 줄이 보여야 한다
T tc qdisc del dev $DEV root          # 되돌리기 (Pod를 지워도 풀린다)
```

| # | 무엇 | 어디서 | 예상 |
|---|---|---|---|
| 1 | 걸렸나 | (가) 패킷 수 · (나) `tc qdisc show` | 규칙 · netem 줄이 보인다 |
| 2 | step이 느려지나 · 멈추나 | `train_step_seconds`(step 시간) · `train_current_step` | 느려진다(멈추면 ⑩ 버리기와 같은 경로) |
| 3 | 죽나 · 남는 줄 | ⑩의 Loki 조회 | 모른다 — 이것을 보려는 시험이다. ⑩의 두 줄(`Watchdog caught collective operation timeout` · `ncclRemoteError`)과 글자 단위로 비교 |
| 4 | 울리는 것 | `ALERTS` | 안 죽고 느리기만 하면 `FailoverStraggler`(한 랭크만 느릴 때, 10분) 또는 아무것도 없음 |

**kind에서 확인한 것(12/02, 2노드 · 서로 다른 노드의 Pod 둘 · ping)**: (가) 0% → 52.5% 손실, 비우면 0%. (나) 왕복 0.2ms → 101ms · 손실 10%, 지우면 원래대로. Pod 삭제 때 netem도 풀린다.
**EKS에서 처음 볼 것**: GPU 노드(AL2023) 커널에 netem(`sch_netem`) · `xt_statistic`이 있는지 — 없으면 명령이 오류로 끝난다(아무것도 안 걸린 것, 되돌릴 것 없음). (가)만 되면 (가)만 한다.

### ⑪ S3 권한 회수

학습 Pod는 Pod Identity로 `<클러스터>-trainer-role`을 쓴다(IaC `modules/eks/roles.tf`). 그 역할에 S3 거부 정책을 잠깐 붙인다. **그 클러스터의 모든 학습 작업이 영향을 받는다 → 그 클러스터에 대상 작업 하나만 남기고 하고, 붙어 있는 동안 새 작업을 내지 않는다.** Terraform apply가 없는 시간에 한다.
예상: 학습 중인 trainer는 안 죽는다(체크포인트 사이드카가 업로드 실패를 삼키고 그 step만 미승인). 재시작하면 새 세대의 `ckpt-init`이 승인본을 못 받아 실패하고, 재시작 3회 뒤 REJECTED로 끝난다 → **작업 하나를 버린다.**

```bash
ROLE=devoops-prod-eks-a-trainer-role; P="--profile devoops"
aws iam list-role-policies --role-name $ROLE $P          # 전: 원래 정책 이름을 적어 둔다
date '+%T'
aws iam put-role-policy --role-name $ROLE --policy-name gpu191-deny-s3 $P \
  --policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","Resource":"*"}]}'
# 1) 다음 체크포인트 저장까지 기다려 사이드카 줄을 본다  2) ①처럼 워커를 죽여 재시작을 일으킨다 → ckpt-init 줄을 본다

# 되돌리기
aws iam delete-role-policy --role-name $ROLE --policy-name gpu191-deny-s3 $P
aws iam list-role-policies --role-name $ROLE $P          # 후: `gpu191-deny-s3`가 없고 원래 이름만 남아야 한다
```

| # | 무엇 | 어디서 | 예상 |
|---|---|---|---|
| 1 | 학습 중 | Loki 그 작업의 `ckpt-sidecar` 줄 · `train_current_step` | `AccessDenied` 줄, step은 계속 오른다 |
| 2 | 재시작 뒤 | Loki `ckpt-init` 줄 · Pod 상태 | `init.download_failed` · `AccessDenied`, Pod `Init:Error` |
| 3 | 어떤 알람이 잡나 | Alertmanager | `FailoverPodExit`는 trainer만 봐서 안 울릴 것 → `FailoverJobFailed`가 잡는지 |
| 4 | 끝 | `recovery_rejected_total` · Slack | 재시작 3회 뒤 `RecoveryRejected`(헛된 재시작 = ADR-45가 줄이려는 것). 횟수와 걸린 시간을 적는다 |

**11/30 결과**: 학습 중에는 예상대로다 — trainer는 계속 돌고, 두 랭크의 `ckpt-sidecar`가 5초마다 `sidecar.error … (AccessDenied) when calling the PutObject operation`을 남기며, 알람은 없다(`train_last_checkpoint_step`은 저장 기준이라 계속 오른다).
재시작 뒤는 예상과 다르다: 새 세대 `ckpt-init`이 `init.download_failed … (403) when calling the HeadObject operation: Forbidden`으로 실패하자 **컨트롤러가 재시작 1회 만에 HOLD**했다(`RecoveryHold`, 워커를 죽인 지 약 2분 20초 뒤. REJECTED 아님). 분류기는 두 번 다 `app` · `restart_in_place`를 냈다.
**12/04 결과**(컨트롤러 2.28.0, GPU-345): 위 「예상」의 「재시작 3회 뒤 REJECTED」와 11/30의 「재시작 1회 뒤 HOLD」는 옛 동작이다. 지금은 `ckpt-init`이 403으로 실패하면 컨트롤러가 분류기를 기다리지 않고 **바로 HOLD**한다(`RecoveryHold` 사유 `init_non_transient_failure`). 거부 정책이 붙은 채 제출한 작업은 제출 26초 뒤 HOLD · 재시작 0회, 워커를 죽여 올린 새 세대는 세대 2가 생기고 약 25초 뒤 HOLD · 세대 3 없음. 분류기는 여전히 `app` · `restart_in_place`를 내고 컨트롤러가 그 권고를 HOLD로 막는다. 값과 타임라인은 `docs/measurements/2026-12-04-init-s3-403.md`.
**12/09 결과**(분류기 1.76.1, 모델 조치 켜짐, GPU-191): 거부 정책이 붙은 채 제출하면 분류기가 모델 판정으로 `infra` · `hold`를 1건 낸다(재시작 권고 아님, 403 뒤 50초). 컨트롤러가 자체 HOLD(`init_non_transient_failure`)와 분류기 사건의 HOLD(`classifier_hold`)를 따로 세어 `RecoveryHold`가 2건 왔고, 같은 날 컨트롤러 2.34.4에서 먼저 기록된 HOLD에 연결하도록 고쳤다(고친 뒤 확인은 아직). 작업을 그 클러스터로 보내려면 다른 클러스터의 빈 학습 노드 수보다 큰 GPU 수로 제출한다. 값은 `docs/measurements/2026-12-09-model-action-vpn-cut.md` 2절.
끝나면 HOLD로 남은 작업을 UI에서 중단한다.

### ⑫ 디스크 채우기

trainer 컨테이너에서 체크포인트 볼륨(`/ckpt`, 크기 한도가 있는 emptyDir)을 한도 넘게 채운다. 노드 디스크 전체는 채우지 않는다(다른 Pod까지 영향).
예상: `No space left` 줄이 아니라 kubelet이 Pod를 쫓아낸다(`Evicted`).

```bash
POD=<랭크 1 Pod>
kubectl -n training get pod $POD -o jsonpath='{range .spec.volumes[?(@.name=="ckpt")]}{.emptyDir.sizeLimit}{"\n"}{end}'   # 한도
kubectl -n training exec $POD -c trainer -- df -h /ckpt
date '+%T'
kubectl -n training exec $POD -c trainer -- sh -c 'fallocate -l <한도보다 조금 크게, 예 21G> /ckpt/gpu191.fill || dd if=/dev/zero of=/ckpt/gpu191.fill bs=1M count=<MiB>'

# 되돌리기 (Pod가 쫓겨났으면 볼륨째 사라져 할 것이 없다)
kubectl -n training exec $POD -c trainer -- rm -f /ckpt/gpu191.fill
```

| # | 무엇 | 어디서 | 예상 |
|---|---|---|---|
| 1 | Pod 상태 | `kubectl -n training get pod $POD` · `kubectl -n training get events` | `Evicted`(사유에 `ephemeral local storage` · `ckpt`). 몇 초 뒤인지 적는다 |
| 2 | 남는 줄 | 위 Loki 조회 | trainer에 `No space left`가 찍히는지(쫓겨나기 전에 저장이 실패하면) · 사이드카 줄 |
| 3 | 어떤 알람이 잡나 | Alertmanager · `gpu.fault` | `FailoverPodExit`의 `reason` 값, 안 울리면 `FailoverJobFailed` |

**11/30 결과**(한도 40Gi에 42G): 약 91초 뒤 `Evicted`(`Usage of EmptyDir volume "ckpt" exceeds the limit "40Gi"`), trainer는 종료 코드 137 · `ContainerStatusUnknown`. **`No space left` 줄은 없다**(남는 것은 `Process 1 got signal: 15`뿐).
`FailoverPodExit`는 안 울린다(쫓겨난 Pod에는 `kube_pod_completion_time`이 없다) → `FailoverJobFailed`가 잡아 주입 171초 뒤 `gpu.fault`(`app` · `restart_in_place`, `node` 없음). 컨트롤러는 옛 노드에 다시 띄웠고 마지막 승인 step부터 이어 갔다. 쫓겨난 Pod는 `kubectl get pods`에 `Init:Error`로 보인다.
**11/30 오후 재시험**(분류기 1.56.0): 약 40초 뒤 `Evicted`, 주입 68.6초 뒤 `gpu.fault`가 **`infra` · `restart_in_place` · 쫓겨난 Pod의 노드**로 나갔다(알람은 그대로 `FailoverJobFailed`).


### ⑬ VPN 단절 (GPU-220, 2026-12-09 첫 실행)

사이트 원인 구분(`docs/classifier.md` 10절)의 첫 실전 검증이다. EKS는 그대로 두고 온프레 ↔ AWS 터널 2개만 끊는다. **켜져 있어야 한다**(`SITE_EVIDENCE=true` · `site_recovered`). 꺼진 채로 하면 지금까지처럼 `site` · `fence_evacuate`가 나가 실제 대피가 시작된다.

- 끊는 것은 pfSense 쪽이다(IPsec 터널 2개 비활성). **박기현과 시각을 맞추고 박기현이 한다** — pfSense 22 · 443을 내가 반복해 두드리지 않는다(sshguard). 주 · 대기 둘 다 해당하는지도 박기현에게 확인
- 끊긴 동안 관리 클러스터 → EKS API · EKS → Mimir · Loki · Kafka가 전부 끊긴다. EKS의 Kafka 재시도는 메모리 30분(ADR-46)이라 **5분만** 끊는다
- 학습 작업은 대상 EKS에 1개 이상 돌고 있어야 사건이 나간다. 펜싱하지 않는다

```bash
# 끊기 전: 근거 지표가 신선한지 (둘 다 60 미만)
curl -sG http://172.30.0.35:9009/prometheus/api/v1/query --data-urlencode \
  'query=time() - site_evidence_last_success_timestamp_seconds' | jq -r '.data.result[]|[.metric.api,.value[1]]|@tsv'
# T0 = 박기현이 터널을 끊은 시각(date '+%T'). 끊긴 뒤 AWS가 DOWN으로 바꾸는 데 걸린 시간을 잰다 (범위 조회)
curl -sG http://172.30.0.35:9009/prometheus/api/v1/query_range --data-urlencode 'query=site_evidence_vpn_tunnels_up' \
  --data-urlencode "start=$(date -v-15M +%s)" --data-urlencode "end=$(date +%s)" --data-urlencode step=15 \
  | jq -r '.data.result[0].values[]|[(.[0]|todate),.[1]]|@tsv'
```

기대: T0 + 약 2분 15초에 `FailoverSiteDown` → 작업마다 `network` · `hold`, `site_evidence.cause: management_path`(터널 0 · 인스턴스 정상). 컨트롤러는 대피하지 않는다. 터널을 되살리면 지표가 돌아온 뒤 약 1분에 `FailoverSiteRecovered` → 작업마다 `site` · `none`, `site_evidence.state: recovered` · `job_running: true`.

볼 것: ① 터널 DOWN 반영 지연이 135초보다 짧은가(길면 첫 사건의 `cause`가 `undetermined`다. 조치는 똑같이 `hold`) ② 컨트롤러가 `hold`를 어떻게 처리하는가(DynamoDB 복구 기록) ③ 정상화 사건이 컨트롤러에 `IGNORED`로 기록되는가(HOLD는 정상화 사건으로 풀리지 않는다, 한송이 2026-12-09) ④ 끊긴 동안 학습이 계속 돌았는가(되살린 뒤 step). 확인 명령: `kubectl -n monitoring logs deploy/classifier --since=15m | grep -E 'site|published'`.

**12/09 결과**(분류기 1.76.1, eks-a 작업 1개): 박기현이 17:18:24에 터널 2개를 끊고 약 5분 뒤 살렸다. AWS가 둘째 터널까지 DOWN으로 바꾼 것은 T0 + 126초, `FailoverSiteDown`은 + 116초, 사건 `network` · `hold`(`cause: management_path`)는 + 130초 — 반영이 발행 4초 전이라 `undetermined`로 나갈 수도 있는 여유다. 컨트롤러는 HOLD `collector_unhealthy`로 기록하고 대피하지 않았으며 학습은 끊긴 동안 계속 돌았다. 살린 뒤 `site` · `none` 정상화 사건이 나갔고 컨트롤러는 `IGNORED`로 기록했다 → **HOLD는 정상화 뒤에도 남는다.** 대상 작업은 끊기 6분 이상 전에 제출한다(직전에 낸 작업은 학습을 시작하지 못해 사건이 없었다). 값은 `docs/measurements/2026-12-09-model-action-vpn-cut.md` 3절.

### HOLD가 나면

`RecoveryHold` 알람이 Slack `#alerts-gpu`에 와야 한다(Slack 화면은 사용자가 확인). `recovery_hold_total{job_id, reason}`가 늘었는지 같이 적는다.

### 시각 기록표

주입마다 한 줄. 시각은 KST, 원 시각을 남기고 차이는 나중에 계산한다(정의가 바뀌어도 다시 계산할 수 있게).
주입 시각을 기계가 남기는 곳은 없다(Kafka `fault.injection` 토픽은 11/20 삭제, ADR-33 사람이 CLI로 주입). T0은 주입 명령 바로 앞에 `date '+%H:%M:%S'`를 같이 쳐서 그 출력을 적는다.
**주입 직후 T0을 `data.injections`에도 넣는다**(GPU-239). 넣어야 「장애 복구」 대시보드의 장애 목록(`data.v_incidents`)이 그 시각을 장애 시작으로 쓴다. 안 넣으면 분류기 첫 신호 시각이 장애 시작이 돼(`start_source` `signal`) 감지 시간을 잴 수 없다. 방법은 Data `collector/README.md`의 두 가지(결과는 같다), 팀 공용 시험 기록(Confluence 38994004)에도 한 줄 남긴다. `node` 칸은 비울 수 없다 — 노드가 대상이 아닌 주입(⑪)은 워커를 죽일 랭크의 노드를 넣고 메모에 적는다.

```bash
# DB에 붙을 수 있는 곳에서 (팀 시험 기록의 방법). 시간대가 없으면 KST
python -m collector.injection add --at "2026-11-20 14:03:21" --node <노드> --kind trainer_kill --job <job_id> --note "rank 1 kill -9"
# 맥에서는 DB에 바로 못 붙는다(pg_hba) → DB VM에서 SQL로. `-t`가 없으면 sudo가 비밀번호를 못 물어 실패한다(비밀번호는 SSH · sudo 두 번)
ssh -t <DB VM> "sudo -u postgres psql -d gpuf_data -c \"SET ROLE data_app; INSERT INTO data.injections (injected_at, node, job_id, kind, note) VALUES ('2026-11-20 14:03:21+09', '<노드>', '<job_id>', 'trainer_kill', 'rank 1 kill -9')\""
```

| 주입 | 작업 · 세대 · 노드 | T0 주입 | 주입 해제 | T1 원본 신호(`dedup_key` epoch) | T2 알람 발화(Alertmanager) | T3 발행(Loki `event.published`) | T4 `recovery.decided` | T5 `job.resumed`(Pod 준비) | T6 첫 진행 step(`v_incidents` `resumed_at`) | 결과 · 메모 |
|---|---|---|---|---|---|---|---|---|---|---|
| ① kill -9 | | | | | | | | | | |
| ② Xid 79 | | | | | | | | | | |
| ② Xid 48 | | | | | | | | | | |
| ③ dcgmi Xid | | | | | | | | | | |

감지 = T3 − T0, 분류 = T3 − T1, Pod 준비 = T5 − T3, 복구 = T6 − T3(11/26부터. T6 = 새 세대가 마지막 승인 step 다음 step을 실제로 진행한 첫 시각, 「장애 복구」 장애 목록의 재개 시각 칸). 끝나면 `docs/measurements/`로 옮긴다.

**11/23 결과**(① 두 번 · ③ 한 번, observe): ① 88.9초 → 평가 지연을 15초로 줄인 뒤 33.8초, ③ 36.9초. 다른 랭크는 Job이 삭제해 `gpu.fault`는 한 건만 나가고, 죽은 Pod는 약 37초 뒤 지워지며, 워커를 죽여도 Xid 45는 나지 않았다. 값과 타임라인은 `docs/measurements/2026-11-23-fault-injection.md`.
**11/25 결과**(① 세 번, 실행 모드): 1차는 죽은 Pod가 14초 만에 지워져(JobSet Failed → MultiKueue가 EKS 쪽 JobSet 정리) `FailoverPodExit`가 못 봤고 `gpu.fault`가 안 나갔다 → `FailoverJobFailed`(관리 클러스터 JobSet 실패)를 더한 뒤 2차 47.9초 · 3차 38.9초에 발행. 3차에서 처음 자동 재제출이 됐지만 새 세대 trainer가 옛 세대 주소를 기다리며 멈췄다(relocator 2.5.3에서 고침, 다음 EKS에서 확인). `job.resumed`는 Pod Ready 기준이라 복구 시간의 끝이 아니다. 값과 타임라인은 `docs/measurements/2026-11-25-fault-injection.md`.
**11/30 결과**(① · ⑫ · ⑩ 2가지 · ④ · ⑪ 각 1회, 실행 모드): ① 35.8초 발행 · 옛 노드에서 재개, ④ 61초 · 사건 1건 · 예비 노드, 나머지는 위 절마다. 값과 타임라인은 `docs/measurements/2026-11-30-fault-injection.md`.
「주입 해제」는 클럭 제한(`nvidia-smi -lgc`) · stress-ng · tc netem처럼 걸어 두는 주입을 푼 시각이다. 한 번에 끝나는 주입(kill -9 · Xid)은 비워 둔다.
**기준선에서 빼는 구간 = T0 ~ (주입 해제와 T6 중 늦은 쪽)** (monitoring-standard.md 2절).

### 끝난 뒤 (EKS를 내리기 전에)

- dcgm-exporter · 엔진 메모리 최대값: `max by (cluster, container) (max_over_time(container_memory_working_set_bytes{container=~"dcgm-exporter|nv-hostengine"}[6h]))` → 두 컨테이너 한도 조정의 근거(내장일 때 합계 약 435MiB, 사이드카로 나눈 뒤 11/23 실측 exporter 99MiB · 엔진 40MiB)
- 주입한 dcgm-exporter Pod를 지웠는지(③)
- `POWER_VIOLATION` 원인: 학습 중 노드와 유휴(spare) 노드의 `rate(DCGM_FI_DEV_POWER_VIOLATION[10m])` 비교(11/19 측정 노트 3절) → 11/23 확인: 유휴에도 초당 약 0.8초씩 오른다. T4에서는 전력 제한 신호로 못 쓴다
- **내리기 전에 `eks_gate.py fence`**(K8s `scheduling/ops/README.md` OFF 절차: 예비 Pod 0 → `fence` → `off-check`). 펜싱 없이 내리면 `FailoverSiteDown`이 분류기로 가서, 남은 작업이 있으면 사이트 장애 사건이 나간다. 손으로 라벨만 붙이면 다시 켤 때 펜싱이 자동으로 안 풀린다(위 「MultiKueueCluster 펜싱 라벨」)

## 다음

~~S3 백엔드~~(11/16) → ~~ArgoCD 원격 등록~~(11/17) → ~~관리 클러스터용 수집 층~~(11/10) → replicas 3 + anti-affinity(Mimir · Loki는 replication_factor 3) → ~~EKS overlay~~(11/18, EKS에서 확인은 11/19) → ~~분류기 본체~~(11/18, 실 클러스터 배포는 남음) · ~~kafka_exporter~~(11/17) · 원인 알람 룰(Xid · Pod 종료 · 스팟 · 사이트).
