# 분류기 설계 (GPU-192)

분류기는 Alertmanager가 보낸 원인 알람을 받아 「무슨 일이 났고 무엇을 추천하는가」를 판정하고, Kafka `gpu.fault`에 이벤트 한 건으로 낸다.
출력 형식은 [fault-event.md](fault-event.md)와 [`schemas/fault-event.v1.json`](../schemas/fault-event.v1.json)이 정본이다. 이 문서는 그 이벤트를 **어떻게 만드는가**를 적는다.

- 위치: 온프레 모니터링 클러스터(ADR-18 · ADR-29), 코드 `classifier/`(Python · FastAPI)
- 판정은 표(룰)가 한다. 표에 없는 신호는 `hold`로 낸다. 표가 원인을 모르고 재시작으로 내는 Pod 종료 사건만 모델의 답으로 조치를 정한다(5.4절)
- 이번 범위 밖: 원인 알람 룰(Loki Xid 룰 · DCGM 룰), 스트래글러 판정, 실 클러스터 배포, 2중화
- 검증: 단위 테스트 `classifier/tests/`, kind 종단 검증 `scripts/classifier-e2e-kind.sh`(런북 `deploy/README.md` 「분류기」). 실 클러스터에는 아직 올리지 않았다

## 1. 흐름

```
Alertmanager 웹훅 ─▶ signals ─▶ enrich ─▶ intended ─▶ rules ─▶ dedup ─▶ publish ─▶ Kafka gpu.fault
 POST /alerts        정규화     Mimir     거르기      표 판정   ±45초    검증+봉투
                                           ▲
                             Kafka job.lifecycle 구독 (의도된 종료 표 · 최신 세대 · 남은 스텝)
```

| 모듈 | 하는 일 |
|---|---|
| `signals.py` | 웹훅의 알람 1건을 내부 신호로 바꾼다. `ts`는 annotation `event_ts`만 쓴다(수신 시각 금지). resolved 알람은 버린다 |
| `enrich.py` | Mimir 조회로 신호에 없는 값을 채운다. 조회가 실패하면 모르는 값으로 둔다(`collector_healthy=false` · `job_id=null`). 아래 표. `job_failed`는 Loki도 조회한다(죽은 노드, 2026-11-26 GPU-288). `pod_exit` · `job_failed`는 같은 로그에서 GPU 메모리 부족 줄도 찾는다(GPU-222). `job_failed`는 그 노드 커널 로그에서 컨테이너 메모리 부족 줄도 찾는다(2026-12-01 GPU-222). `job_failed`는 그 작업의 Pod가 쫓겨났는지와 그 노드의 압박 상태도 Mimir에 묻는다(GPU-191, 3.3절) — 신호가 들어오는 길은 그대로 Alertmanager 웹훅 하나다 |
| `intended.py` | `job.lifecycle`을 읽어 「의도된 종료」 표와 작업별 최신 세대를 유지한다(4절). `job.progress`의 `step` · `total_steps`로 작업 · 세대의 남은 스텝도 기억한다(스트래글러 이득 계산, 3.3절) |
| `rules.py` · `rules.yaml` | 3절 표로 `category` · `suggested_action` · `confidence`를 정한다 |
| `dedup.py` | 같은 사건을 한 번만 낸다. 규칙은 fault-event.md 2.1절(±45초 창, 키와 action이 둘 다 같으면 재발행 안 함). `pod_exit`의 대상은 노드가 아니라 Pod 이름이다(같은 노드에서 거의 동시에 끝난 다른 Pod를 삼키지 않게) |
| `event.py` | 신호 + 판정 + Mimir 값 → v1 장애 이벤트. `event_id`(= trace-id)는 판정마다 새로 만든다 |
| `publish.py` | v1 스키마 검증 → 봉투 → Kafka 발행(6절) |
| `pipeline.py` | 위 단계를 알람 1건마다 순서대로 부르고 결과를 카운터 `classifier_alerts_total{outcome}`로 센다 |
| `app.py` | `POST /alerts` · `/healthz` · `/metrics`. Kafka 전달에 실패한 알람이 있으면 503을 돌려줘 Alertmanager가 다시 보내게 한다(이미 낸 것은 중복 제거로 걸러짐). 대장이 아니면 받은 웹훅을 대장에게 넘긴다(7.1절) |
| `trace.py` | 발행한 사건 1건을 trace 1개(span 3개)로 만들어 Tempo로 보낸다(6.1절). 판정 · 발행과는 따로 돈다 |
| `lease.py` | 대장 선출. 쿠버네티스 Lease를 잡은 Pod 하나만 위 흐름을 돈다(7.1절) |

`enrich.py`가 묻는 것 (site 신호는 작업 목록만 묻는다: `collector_healthy=false` · `az=unknown`. node_lost는 그 노드의 작업 목록 · 신호 시각의 `az` · 클러스터 수집 경로(Agent · 게이트웨이, 그 노드의 Fluent Bit은 빼고)):

| 채우는 값 | 지표 | 기준 시각 | 못 찾으면 |
|---|---|---|---|
| `collector_healthy` | 그 클러스터의 `up{job="prometheus-agent"}` · `up{job="otel-gateway"}`와 그 노드의 `up{job="fluent-bit"}`가 **셋 다 1** | 지금(분류 시점) | `false` → `hold` |
| `job_id` · `generation` | `kube_pod_labels`의 `label_devoops_job_id` · `label_devoops_generation`. `pod_exit`는 Pod 이름으로, 나머지는 `kube_pod_info`로 그 노드의 Pod를 찾는다 | 신호 발생 시각(직전 5분) | `null`. 한 노드에 작업이 둘이어도 `null` → 컨트롤러가 HOLD |
| `gpu_uuid` | 커널 로그 경로 Xid만. dcgm-exporter 지표의 `UUID` 라벨(g4dn은 노드당 GPU 1장) | 신호 발생 시각(직전 5분) | `null` → 중복 제거 대상이 `node`가 된다 |
| `az` | `kube_node_labels`의 `label_topology_kubernetes_io_zone` | 지금 | `unknown` |
| `job_failed`의 `node` · `raw.log_line` | **Loki**(env `LOKI_URL`): 그 클러스터 · `training` · `trainer` 컨테이너에서 Pod 이름이 `job-<job_id>-g<세대 4자리>-…`인 로그 중 `failed (exitcode`가 든 줄을 시간 순으로 1줄. 그 줄의 스트림 라벨 `k8s_node_name`이 `node`, 줄 원문이 `raw.log_line`, 그 노드의 `az`도 채운다. 조회 제한 3초 | 신호 발생 시각 −10분 ~ +1분 | `node: null` · `az: unknown`, `raw.log_line`은 알람 문구. 사건은 그대로 낸다 |
| `pod_exit` · `job_failed`의 메모리 부족 여부 · `raw.log_line` | **Loki**: 같은 조건(클러스터 · `training` · `trainer` · 그 작업 · 세대의 모든 Pod)에서 `CUDA out of memory`가 든 줄을 시간 순으로 1줄. 있으면 `refuse`(3.3절), `job_failed`는 `node`도 이 줄의 Pod 것을 쓴다. `pod_exit`는 종료 사유가 `OOMKilled`가 아니고 작업 · 세대를 알 때만 조회. 조회 제한 3초 | 신호 발생 시각 −10분 ~ +1분 | 메모리 부족이 아닌 것으로 본다(`restart_in_place`) |
| `pod_exit` · `job_failed`의 학습 코드 오류 여부 · `raw.log_line` | 메모리 부족 줄이 없을 때만. **Loki**: 같은 조건(그 작업 · 세대의 모든 trainer Pod)에서 **파이썬 예외 줄**(트레이스백 마지막 줄 = `이름Error:` · `이름Exception:`으로 시작, torchrun 머리말 `[rank0]: ` 허용)을 시간 순으로 1줄. 예외 종류가 코드 문제뿐인 10종(`SyntaxError` · `IndentationError` · `ImportError` · `ModuleNotFoundError` · `NameError` · `UnboundLocalError` · `TypeError` · `AttributeError` · `KeyError` · `IndexError`)이면 그것으로 끝. 그 밖의 예외는 세대 1일 때만 **Mimir**에 진행을 묻는다: `max(max_over_time(train_current_step{그 작업 · 세대}[15m]))`가 없거나 1 미만이면 코드 오류(3.3절). `job_failed`는 `node`도 이 줄의 Pod 것을 쓴다. 조회 제한 3초씩 | 예외 줄 = 신호 발생 시각 −10분 ~ +1분, 진행 = 지금 | 코드 오류가 아닌 것으로 본다(`restart_in_place`) |
| `job_failed`의 컨테이너 메모리 부족 여부 · `node` · `raw.log_line` | 위 줄이 없을 때만. **Mimir**: 그 작업 · 세대 Pod의 UID(`kube_pod_info`의 `uid`, 지금 시각에서 10분 창) → **Loki**: 그 클러스터 커널 로그(`service_name="kernel"`)에서 `oom-kill:constraint=CONSTRAINT_MEMCG`가 들고 cgroup 경로에 그 UID(`pod6dfe8f6f_e560_…`)가 있는 줄을 시간 순으로 1줄. 있으면 `refuse`(3.3절), 그 줄의 `k8s_node_name`이 `node`. 조회 제한 3초씩 | 신호 발생 시각 −10분 ~ +1분 | 메모리 부족이 아닌 것으로 본다 |
| `pod_exit`(`OOMKilled`) · `job_failed`의 노드 전체 메모리 부족 여부 · `raw.log_line` | 위 커널 로그 조회에서 한도 줄(`CONSTRAINT_MEMCG`)을 못 찾았을 때만, 같은 Pod UID로 `oom-kill:constraint=CONSTRAINT_NONE` 줄을 한 번 더 찾는다(시간 순으로 1줄). 둘 다 있으면 한도 초과로 본다. 한도 줄 조회가 실패했으면 이 조회도 하지 않는다. trainer 로그의 줄로는 정하지 않는다(학습 코드가 찍을 수 있다). 있으면 노드 전체 부족으로 본다(3.3절). `pod_exit`는 종료 사유가 `OOMKilled`이고 작업 · 세대를 알 때만 조회 | 신호 발생 시각 −10분 ~ +1분 | 노드 전체 부족이 아닌 것으로 본다(종료 사유 · 한도 줄대로 `refuse`) |
| `straggler`의 step 시간 두 개 | 그 작업 · 세대의 5분 평균 step 시간 `sum(rate(train_step_seconds_sum{phase="steady"}[5m])) / sum(rate(train_step_seconds_count{phase="steady"}[5m]))`. FSDP는 랭크가 같이 나아가 step 시간이 랭크마다 같으므로 작업 전체로 본다. `job_id` · `generation` · `node`는 알람 라벨에서, `gpu_uuid`는 Xid와 같은 식으로 노드에서 찾는다 | 느린 값 = 지금, 정상 값 = 신호 발생 시각(느려진 시각) 1분 전 | 하나라도 없으면(시작부터 느렸음 · 조회 실패) 이득을 계산할 수 없다 → `hold`, `straggler_evidence` 없이 낸다 |
| site의 작업 목록 | 그 클러스터의 `kube_pod_labels` 중 `kube_pod_status_phase{phase="Running"}`이 1인 Pod를 작업별로 묶고 세대는 가장 큰 값 | 신호 발생 시각 = 마지막 샘플(직전 5분) | 조회 실패 → `job_id` 없는 사건 1건(컨트롤러 HOLD). 0개 → 사건 없음(`outcome="no_jobs"`). 단 그 시각에 그 클러스터 KSM(`up{job="kube-state-metrics"}`)이 1이 아니었으면 0개가 아니라 「모름」 → 조회 실패와 같다 |
| node_lost · spot의 작업 | site와 같은 식에 그 노드(`kube_pod_info{node}`)로 거른다 | 신호 발생 시각(직전 5분). node_lost = 마지막 Ready 샘플, spot = 예고를 처음 본 시각 | 작업 1개 → 그 작업의 사건. 0개 → 사건 없음(예비 노드 등, KSM이 그 시각에 1이었을 때만). 조회 실패 · 작업 여럿 → `job_id` 없는 1건(컨트롤러 HOLD) |
| `pod_exit` · `job_failed`: 그 작업의 노드가 죽는 중인가 | 그 작업 · 세대의 Pod가 있던 노드(`kube_pod_info` + `kube_pod_labels`, 최근 10분) 가운데 `kube_node_status_condition{condition="Ready", status="true"}`가 1이 아닌 노드. 그 클러스터 KSM이 긁히고 있을 때만(`FailoverGpuNodeLost`와 같은 조건). 4절 표에서 쓴다(GPU-220) | 지금(판정 시점) | 조회 실패 → 확인하지 못한 것으로 보고 바로 판정한다 |

## 2. 알람 → 분류기 라벨 계약

분류기로 보낼 알람 룰은 아래를 지킨다. Alertmanager는 `pipeline="failover"` 라벨이 붙은 알람만 분류기 웹훅으로 보낸다.

| 종류 | 이름 | 필수 | 뜻 |
|---|---|---|---|
| 라벨 | `pipeline` | 모든 알람 | 값 `failover` |
| 라벨 | `signal` | 모든 알람 | `xid` · `pod_exit` · `job_failed`(이벤트 `source: pod`) · `spot` · `site` · `site_recovered`(이벤트 `source: site`, 10절) · `node_lost`(이벤트 `source: node`) · `straggler` · `stall`(이벤트 `source: pod`, 3.4절) |
| 라벨 | `source` | `xid`만 | `dmesg`(커널 로그 경로) 또는 `dcgm`(dcgm-exporter 지표 경로: 필드 230 마지막 번호 + Xid 번호별 횟수). 나머지 신호는 `signal`에서 정해진다 |
| 라벨 | `cluster` | 모든 알람 | 예 `eks-a` |
| 라벨 | `node` | `site` · `job_failed` · `stall` 제외 | 노드 이름 |
| 라벨 | `gpu_uuid` | `xid`(알 수 있을 때) | `GPU-…`. 커널 로그 경로는 PCI 주소만 알므로 비워 두면 분류기가 dcgm-exporter 라벨로 찾는다 |
| 라벨 | `xid` | `xid` | 번호 |
| 라벨 | `pod` · `reason` | `pod_exit` | 학습 컨테이너(`trainer`)가 끝난 Pod와 종료 사유(`Error` · `OOMKilled` …) |
| 라벨 | `job_id` · `generation` | `job_failed` · `straggler` · `stall` | `job_failed`: 실패한 학습 작업과 세대(관리 클러스터 JobSet 라벨 `devoops/job-id` · `devoops/generation`). `straggler`: 느린 랭크의 작업과 세대(trainer 지표 라벨). `stall`: 멈춘 작업과 세대(trainer 지표 라벨). 이 세 신호만 알람이 작업을 직접 준다 |
| 라벨 | `exit_code` | `pod_exit`(알 수 있을 때) | 종료 코드. kube-state-metrics는 재시작하지 않는 컨테이너의 종료 코드를 내지 않아 지금 룰은 비워 보낸다(2026-11-18 kind 확인). 종료 원인은 코드가 아니라 사유와 `job.lifecycle`로 가린다(ADR-43) |
| annotation | `event_ts` | 모든 알람 | **원본 신호 발생 시각**(UTC). 룰 평가 시각이 아니다 |
| annotation | `log_line` | 있으면 | 근거가 된 로그 한 줄 |
| annotation | `ratio` | `straggler` | 그 랭크의 GPU 계산 시간 ÷ 랭크 중앙값(예 `1.60`). 사건의 `raw.value`로 나간다 |

- 필수 값이 빠진 알람은 이벤트를 만들지 않고 카운터 `classifier_signals_rejected_total`만 올린다.
- 분류기는 env `ENABLED_SIGNALS`에 적힌 종류만 받는다(기본 `xid,pod_exit`). 그 밖의 `signal`은 계약에 맞아도 이벤트를 만들지 않는다(`outcome="disabled"`). Alertmanager 라우팅이 틀리거나 누가 알람을 직접 넣어도 `site`의 `fence_evacuate`가 나가지 않게 하는 두 번째 잠금이다. `site` · `spot` · `node_lost` · `job_failed` · `straggler` · `stall`을 켤 때는 라우트와 이 값을 같이 바꾼다(`node_lost` 라우트는 2026-11-24에 미리 열어 둠).
- 룰은 `deploy/monitoring-cluster/storage/mimir/rules/failover.yml`에 있다(2026-11-18): `FailoverXidDcgm`(`xid` · `dcgm`) · `FailoverPodExit`(`pod_exit`) · `FailoverSiteDown`(`site`) · `FailoverGpuNodeLost`(`node_lost`, 2026-11-24: GPU 노드만 사라지고 클러스터 지표는 계속 올 때) · `FailoverJobFailed`(`job_failed`, 2026-11-25: 관리 클러스터 JobSet이 실패로 끝남) · `FailoverStraggler`(`straggler`, 2026-11-26 GPU-296: 한 랭크의 GPU 계산 시간이 랭크 중앙값의 1.5배를 10분째 넘음) · `FailoverTrainingStalled`(`stall`, 2026-12-08 GPU-284: trainer는 살아 있는데 step이 90초째 안 오름, 3.4절). 커널 로그 경로 Xid는 Loki 룰 `FailoverXidKernel`(`xid` · `dmesg`, `deploy/monitoring-cluster/storage/loki/rules/xid.yml`, 2026-11-27 GPU-218)이다: EKS 커널 로그의 `NVRM: Xid` 줄마다 알람 하나, `event_ts` = 줄 시각, `log_line` = 원문, `gpu_uuid`는 비운다. 실제 드라이버 줄로는 아직 확인 전이다(8절). 스팟 회수 예고는 `FailoverSpotNotice`(`spot`, 2026-11-27 GPU-219)다: GPU 노드의 `spot-notice-exporter`(`deploy/eks/spot-notice-exporter`)가 그 노드 IMDS `spot/instance-action`을 5초마다 읽어 예고를 처음 본 시각을 지표로 내고, 그 값이 `event_ts`다. 라우트와 `ENABLED_SIGNALS`에는 아직 없어 사건으로 나가지 않는다(8절).
- 룰은 사건 직후 1~3분만 울리고(사이트는 8분), 그동안 `event_ts`가 바뀌지 않게 쓴다. **`straggler`만 예외**로 느린 동안 계속 울린다: `event_ts`는 느려지기 시작한 시각(알람이 pending이 된 시각, ruler의 `ALERTS_FOR_STATE`)으로 고정하고, 분류기가 작업 · 세대 · 노드마다 1건만 낸다(3.3절. 옮기라고 낸 뒤에도 계속 느리면 10분 간격으로 2번까지 다시 낸다). `stall`도 멈춘 동안(약 6분 30초까지) 계속 울린다: `event_ts`는 멈추기 시작한 시각으로 고정하고 분류기가 작업 · 세대마다 1건만 낸다(3.4절). `event_ts`가 평가할 때마다 밀리면 중복 제거 창(±45초)을 벗어나 같은 고장이 여러 번 나간다.
- `ckpt-init` 종료는 `pod_exit`로 보내지 않는다. 복구 컨트롤러가 `job.init_failed`를 직접 구독한다.

## 3. 판정 표 (초안, 값은 전부 가설)

위에서부터 먼저 맞는 행을 쓴다. `confidence`는 자리 표시이고 5주차 주입 실험 뒤 고친다.

### 3.1 공통 규칙 (표보다 먼저)

| 조건 | 결과 | 근거 |
|---|---|---|
| Xid 45 · 174 | 이벤트 없음(버림) | 45 = 앞선 오류의 뒤처리, 174 = 프로세스가 죽었다는 정보(카탈로그 `IGNORE`). 둘 다 컨트롤러 조치(Pod 종료)가 만드는 Xid라 사건을 내면 루프가 된다 ([worker-agents.md](worker-agents.md)) |
| 종료 사유 `Completed`, 종료 코드 0(코드가 있을 때) | 이벤트 없음 | 정상 완료. 펜싱 종료는 아래 「의도된 종료」로 걸러진다(ADR-43, 옛 종료 코드 75는 11/25 GPU-223에서 무시 목록에서 뺌) |
| 의도된 종료(4절) | 이벤트 없음 | 김현수 답 2026-11-18 (GPU-120) |
| `collector_healthy=false`이고 site가 아님 | 표의 `category`는 그대로, `suggested_action=hold` · `confidence` 0.5 | 스키마 강제 규칙. 예시 08 |

### 3.2 Xid

| Xid | category | suggested_action | confidence | 근거 |
|---|---|---|---|---|
| 13 · 31 · 43 · 68 · 109 | `app` | `restart_in_place` | 0.8 | NVIDIA device plugin이 「앱 오류」로 보고 GPU 건강 검사에서 빼는 목록. 예시 03 |
| 94 | `hw` | `restart_in_place` | 0.8 | 격리된 메모리 오류: 그 앱만 영향, 다른 앱은 그대로. 카탈로그 즉시 조치 `RESTART_APP`(GPU 리셋은 편할 때). 오류 격리는 A100부터라 **T4에선 안 나옴** |
| 11 · 25 · 32 · 69 · 83 | `app` | `restart_in_place` | 0.7 | 푸시 버퍼 오류(11 · 25) · PBDMA 오류(32) · 그래픽 클래스 오류(69) · NVDEC1(83, 68과 같은 종류). 카탈로그 즉시 조치 `RESTART_APP`. 32는 카탈로그 「XID Parsing Policy」가 31과 함께 User-App으로 분류 |
| 8 · 60 · 70 · 71 · 72 · 75 · 76 · 77 · 85 · 183 | `driver` | `restart_in_place` | 0.6 | GPU 처리 멈춤(8) · SEC2(60) · 복사 엔진 CE3~CE9 · GSP 메모리 부족(183). 카탈로그 `RESTART_APP`. 앱 탓이라 단정할 근거가 없어 `driver` · 낮은 confidence |
| 48 | `hw` | `reset_then_migrate` | 0.9 | 고칠 수 없는 2비트 ECC 오류. 예시 02 |
| 64 · 95 · 140 · 175 | `hw` | `reset_then_migrate` | 0.85 | 64 = 메모리 페이지 폐기(T4) · 행 리매핑(Ampere 이후) 기록 실패, 95 = 격리 안 된 메모리 오류(여러 앱 영향, A100부터라 **T4에선 안 나옴**), 140 = 복구 못 한 ECC, 175 = 메모리 부분 정지. 모두 카탈로그 즉시 조치 `RESET_GPU` |
| 62 · 158 | `hw` | `reset_then_migrate` | 0.7 | PMU(내부 마이크로컨트롤러) 정지 · GPU 치명 타임아웃. 카탈로그 `RESET_GPU` |
| 119 · 120 · 184 | `driver` | `reset_then_migrate` | 0.5 | GSP RPC 타임아웃 · GSP 오류(119 짝) · BAD_TSG(리셋 전까지 새 GPU 컨텍스트 못 만듦). 카탈로그 `RESET_GPU`, 119 · 120 조사 조치 `REPORT_ISSUE`. 원인 후보가 HW · 드라이버 · 메모리 · 버스 · 열 · FB로 넓어 confidence를 낮게. 119가 3번 연속이면 드라이버가 Xid 154를 함께 낸다 |
| 79 | `hw` | `isolate_migrate` | 0.95 | GPU가 버스에서 떨어짐. 예시 01 |
| 63 · 92 | `hw_warn` | `none` | 0.9 | 페이지 폐기 기록 · 1비트 오류 빈발. 전조라 기록만 (fault-event.md 3절, MON-STD-03) |
| 37 · 38 · 44 · 66 · 67 · 154 | `driver` | `none` | 0.9 | 드라이버 펌웨어 오류(카탈로그 `IGNORE`) · 154 = 드라이버가 복구 조치 힌트를 바꿈. 기록만. 154는 다른 Xid와 함께 나고 조치는 그 Xid가 정한다. 힌트 문구(리셋 · 재부팅 등)는 dcgm 경로로 안 와서 커널 로그 경로(GPU-218)가 생기면 다시 본다 |
| 171 · 172 | `hw` | `none` | 0.9 | 48의 보조 정보(DRAM · SRAM 구분). 조치는 48이 한다 |
| 그 밖 | `hw` | `hold` | 0.3 | 표에 없는 번호는 사람이 본다. 5절 |

64 · 94 · 95 · 119 근거(11/25, GPU-225): NVIDIA Xid 카탈로그 `Xid-Catalog.xlsx`(https://docs.nvidia.com/deploy/xid-errors/analyzing-xid-catalog.html 에서 받음)의 XIDs 시트 「Tenant In-Operation Action」(즉시 조치) 열과 Guidance Classes 시트 정의, 그리고 옛 판 원문(https://docs.nvidia.com/deploy/xid-errors/archive/index.html 4.7 · 4.11 · 4.13절). `reset_then_migrate`는 컨트롤러에서 「격리 + 예비로 이전, GPU 리셋은 나중에 사람이」다(fault-event.md 3.1). 우리 GPU = Tesla T4 · 드라이버 580.178.04(11/25 dcgm 라벨).

나머지 번호(11/25, GPU-225 2차, 사용자 결정 「T4에서 날 수 있으면 웬만하면 다」): 카탈로그에는 T4 열이 없어서 **A100 열이 YES이고 T4에 없는 기능에 붙은 번호가 아닌 것**을 넣었다. 실제로 T4에서 안 나는 번호가 섞여도 판정이 안 쓰일 뿐 해는 없다. 즉시 조치 → 우리 조치는 `RESET_GPU` → `reset_then_migrate`, `RESTART_APP` → `restart_in_place`, `IGNORE` → `none`(기록만).

- **뺀 번호**(표에 없음 = `hold`): A100 열이 NO인 번호(Hopper 이후) · 46(Windows 전용) · 78(vGPU) · 82 · 86 · 84 · 88 · 89(T4에 없는 NVJPG · OFA · NVDEC2~4) · 106 · 107(SMBPBI 시험 메시지) · 108 · 137(NVLink) · 178(오류 격리 계열, A100부터) · 168(ECC가 꺼졌을 때만)
- **카탈로그와 다르게 둔 기존 행**: 43 = 카탈로그 `IGNORE`인데 우리는 `restart_in_place`(device plugin 앱 오류 목록, 그 앱은 이미 죽음) · 109 = 카탈로그 `XID_154_EVAL` · 79 = `CONTACT_SUPPORT`(`isolate_migrate`가 같은 뜻) · 63 = `RESET_GPU_DEFERRED`(작업이 끝난 뒤 리셋) → 학습을 멈출 일이 아니라 `none` 유지

### 3.3 Xid가 아닌 신호

| signal | 조건 | category | suggested_action | confidence | 근거 |
|---|---|---|---|---|---|
| `spot` | 회수 예고 | `infra` | `evacuate_preemptive` | 1.0 | ADR-36. 예시 05. 작업은 **예고 시각에 그 노드에서 Running인 Pod**로 찾는다. 노드 소실처럼 직전 5분을 보면 방금 끝난 작업의 Pod까지 잡혀 작업이 둘로 보이고 `job_id` 없는 사건이 나간다(12/07 실제 회수: 4분 전 정지된 작업이 같이 잡혀 컨트롤러가 `job_identity_unresolved`로 HOLD, 예고 2분을 못 씀 — GPU-219). **작업 · 세대마다 1건**: 같은 작업의 다른 노드 예고는 첫 사건에 묶는다(로그 `spot.grouped`, 결과 `absorbed`). 12/10 eks-b 실제 회수에서 한 작업의 노드 4대가 15초 사이에 예고 → 노드마다 사건 4건 → 컨트롤러가 첫 건만 복구하고 3건은 HOLD `other`(작업 잠금), 작업 실패는 후보가 4건이라 `ambiguous_job_failure` → Slack `RecoveryHold` 4번(GPU-219). 회수 대상 노드는 AWS가 cordon하므로 사건에 첫 노드만 실려도 새 세대가 회수될 노드로 가지 않는다. 첫 노드의 재전송은 그대로 중복 제거로 가고, 재시작 뒤에도 `gpu.fault`에서 기억을 되돌린다 |
| `site` | 클러스터 수집 끊김 | `site` | `fence_evacuate` | 0.7 | **그때 돌던 작업마다 1건**(컨트롤러가 사건 1건 = 작업 1개로 대피). `job.lifecycle`로 펜싱 · 중단 · 옛 세대인 작업은 뺀다(못 읽으면 작업마다 `hold`). VPN 단절과 구분은 10절(GPU-220, 운영은 12/09부터 켜짐)대로 분류기가 한다. 꺼져 있으면 이 행 그대로이고 구분은 컨트롤러가 한다(fault-event.md 4절). 예시 06. `node` · `gpu_uuid`는 null |
| `node_lost` | GPU 노드가 NotReady · 삭제(클러스터 지표는 계속 옴) | `infra` | `isolate_migrate` | 0.8 | **노드마다 1건, 그 노드에서 돌던 작업만**. 같은 작업의 다른 노드도 사라지면 노드마다 나가고 둘째 건부터는 컨트롤러가 이미 복구 중이라 닫는다(2026-11-24 결정). 다만 지금 컨트롤러는 둘째 건부터를 HOLD `other`로 기록해 그만큼 `RecoveryHold`가 울린다 — 스팟 예고는 그래서 묶었고(위 `spot` 행), 노드 소실은 노드마다 그대로다. 자리가 없으면 디스패처가 다른 클러스터로(ADR-38). `job.lifecycle`로 펜싱 · 중단 · 옛 세대인 작업은 뺀다(못 읽으면 `hold`). 예시 10 |
| `straggler` | 한 랭크가 3분째 느리고, 옮기는 편이 이득 | `straggler` | `evacuate_preemptive` | 0.75 | ADR-37 · GPU-296. **작업 · 세대 · 노드마다 1건**(알람은 느린 동안 1분마다 다시 오지만 이득을 계산해 낸 뒤에는 남은 스텝이 줄어 판정이 달라져도 다시 내지 않는다 — 옮기는 중에 `hold`로 뒤집히면 안 되고, 이득은 처음 판정할 때가 가장 크다). **다시 내기(2026-12-03)**: 이 사건을 낸 뒤 10분이 지나도 같은 세대 · 노드의 알람이 오고 다시 계산해도 옮길 만하면 새 사건으로 다시 낸다(10분 간격, 2번까지 = 최대 3건. `pipeline.py` `STRAGGLER_AGAIN_AFTER` · `STRAGGLER_AGAIN_MAX`). 복구가 HOLD로 끝나 이전이 없었던 노드를 다시 알리기 위한 것이다(12/03 주입 3회). 다시 낸 사건은 `ts` = 다시 낸 시각이라 `dedup_key` · `event_id`가 새로 생기고(`fault.detected`), `duration_seconds`는 느려지기 시작한 때부터 그대로 센다. 그때 옮길 만하지 않으면 안 내고, 아래 `hold` 사건은 다시 내지 않는다. 분류기는 복구 결과를 읽지 않고 시간만 본다. 조건(`rules.yaml` `straggler`): 지속 = 지금 − `event_ts` ≥ 180초(2026-12-02에 600초에서 줄임) **이고** 손해 = 남은 스텝 × (느린 step 시간 − 정상 step 시간) ≥ 2 × C. 느린 step 시간은 느려진 뒤 구간만(1 ~ 5분), 정상 step 시간은 느려지기 1분 전의 5분 평균으로 잰다 — 정상 구간 기록이 없으면(학습 시작부터 느림 · 워밍업 직후) 이득을 못 구해 `hold`다. C(이전 비용 300초, 2026-12-01 실측 뒤 900초에서 낮춤). `straggler_evidence` = `duration_seconds` · `cause_node`(= 사건 `node`) · `estimated_gain_seconds`(손해 − C). 남은 스텝 = `job.progress`의 `total_steps − step`, step 시간은 1절 표. 펜싱 · 중단 · 옛 세대는 버린다. 옮길 자리 · 작업당 1회 · 정책 스위치는 컨트롤러가 본다(지금 스위치는 꺼져 있어 전부 HOLD). 예시 07 |
| `straggler` | 느리지만 위 조건 미달 | `straggler` | `hold` | 0.75 | 증거는 그대로 싣는다(HOLD 이유 확인용). 예시 09 |
| `straggler` | 이득을 계산할 수 없음(그 세대의 `job.progress`를 못 봄 · 시작부터 느려 정상 step 시간이 없음 · Mimir 조회 실패) | `straggler` | `hold` | 0.75 | `straggler_evidence` 없이 낸다(스키마가 세 값을 모두 요구한다). 이유는 분류기 로그 `straggler.gain_unknown`. **이 `hold`는 고정하지 않는다**: 알람이 다시 올 때(1분마다) 다시 계산하고, 판정이 달라지면 같은 `dedup_key`의 `fault.reclassified`로 낸다(같으면 중복 제거가 거른다. 1시간 넘게 모르는 상태가 이어지면 `hold`가 한 번 더 나간다). 알람의 `ratio`가 유한한 수가 아니면(중앙값 0 → `+Inf`) 알람을 거부한다. 수집 경로가 죽었거나 `job.lifecycle`을 못 읽으면 3.1절대로 `hold`(0.5) |
| `pod_exit` | 종료 사유가 `Completed`가 아님, 의도된 종료 아님 | `app` | `restart_in_place` | 0.6 | 반복이어도 그대로 보낸다. 횟수는 컨트롤러만 센다(3회, 4번째는 `REJECTED`) |
| `pod_exit` | 종료 사유가 `OOMKilled` (컨테이너 메모리 한도) | `app` | `refuse` | 0.9 | 한도는 제출본 값이라 다시 띄워도 같은 자리에서 죽는다 → 재시도 없이 실패 확정(한송이 합의 2026-11-26, GPU-222). 컨트롤러 `NEEDS_CONFIG_FIX` |
| `pod_exit` · `job_failed` | 그 작업 · 세대 trainer 로그에 `CUDA out of memory` (GPU 메모리, 종료 사유는 `Error`) | `app` | `refuse` | 0.9 | GPU는 전부 T4 16GB라 옮겨도 같다. **Pod 하나가 아니라 작업 전체 로그**를 본다(Pod 종료 사건은 랭크마다 나가는데 한 랭크만 메모리 부족이면 판정이 갈린다). `raw.log_line` = 그 줄. 줄이 없거나 조회가 실패하면 위 행대로. 수집 경로가 죽었거나 `job.lifecycle`을 못 읽으면 `hold`가 우선 |
| `job_failed` | 그 작업 · 세대 Pod의 UID가 든 커널 로그 `oom-kill` 줄(`CONSTRAINT_MEMCG`)이 있음 (컨테이너 메모리 한도, 죽은 Pod가 지워져 종료 사유를 못 본 경우) | `app` | `refuse` | 0.9 | 2026-12-01 GPU-222. 죽은 Pod가 `FailoverPodExit`보다 먼저 지워지면 `OOMKilled` 사유를 못 보고 trainer 로그에도 `exitcode: -9`뿐이라 `restart_in_place`로 나가 같은 자리에서 또 죽었다(12/01 주입 ⑥ 2회). 커널 줄은 매번 온다. **노드 · 시각이 아니라 Pod UID로 고른다**(같은 노드의 다른 컨테이너가 죽은 줄까지 이 작업 탓이 되면 재시도 없이 거절된다). `node` = 그 줄의 노드, `raw.log_line` = 그 줄(약 600자). 어느 컨테이너인지는 이 줄로 모른다(사이드카가 한도를 넘어도 같은 판정). 12/01 18:20 재주입에서 확인(`47f6d7bc`: 작업 실패 알람으로만 잡혔고 `refuse` · 노드가 나갔다, 측정 노트 8절) |
| `pod_exit` · `job_failed` | 그 작업 · 세대 Pod의 UID가 든 커널 로그 `oom-kill` 줄이 `CONSTRAINT_NONE`임 (한도가 아니라 노드 전체 메모리가 바닥나 커널이 죽임. 종료 사유는 똑같이 `OOMKilled`일 수 있다) | `infra` | `restart_in_place` | 0.8 | 2026-12-14 GPU-222(김현수 질문). 학습 컨테이너 한도 14Gi · 노드가 Pod에 줄 수 있는 메모리 14.76Gi(12/14 Mimir)라 한도 안에서 써도 수집기 · 사이드카와 합쳐 노드가 먼저 바닥날 수 있다 → 사용자 탓이 아니므로 거절하지 않는다. 위 두 행(종료 사유 · 한도 줄)보다 먼저 본다. 같은 노드에 다시 떠서 또 죽으면 컨트롤러의 연속 복구 한도에서 멈춘다. `raw.log_line` = 그 줄. **실제로 본 적은 없다**: 이 줄에 Pod UID(`task_memcg=…`)가 찍힌다는 것은 커널 형식 기준이고, 안 찍히면 못 찾아 위 행대로 `refuse`가 나간다(EKS 주입으로 확인 전) |
| `pod_exit` · `job_failed` | 그 작업 · 세대 trainer 로그의 가장 이른 파이썬 예외 줄이 **학습 코드 오류**: ① 예외 종류가 코드 문제뿐인 10종(2절)이거나 ② 세대 1이 한 step도 못 가고 예외로 죽음 | `app` | `refuse` | 0.8 | 2026-12-04 GPU-356. 코드 문제는 다시 띄워도 같은 줄에서 죽는다: 12/04 작업 `09c20382`가 step 0에서 `RuntimeError: Failed to find C compiler`로 죽었는데 `restart_in_place`가 나가 헛재시작 1회 뒤 35분 만에 HOLD로 끝났다. `raw.log_line` = 그 예외 줄(「코드 문제」라고 단정하는 문구는 넣지 않는다 — ②에는 시작 단계의 권한 · 환경 실패도 섞이고, 그것도 재시작으로는 안 풀린다). **②에서 빼는 것**(재시작하면 풀릴 수 있다 → 아래 행대로): `ChildFailedError`(다른 랭크가 죽은 결과) · `DistBackendError` · `DistNetworkError` · `TimeoutError` · 연결 오류(`Connection…Error` · `BrokenPipeError`) · 줄에 `NCCL` · `CUDA`가 든 것. **가르지 않는 것**: 학습 도중의 `RuntimeError` · `ValueError` · `OSError`(같은 이름으로 통신 · 저장소 · GPU 오류도 나온다) · 특정 step에서만 터지는 버그 · 다시 띄운 세대(2 이상)의 ② · 예외 줄 없이 죽은 것(`SIGKILL` 등). 메모리 부족 줄이 같이 있으면 위 메모리 부족 행이 우선. 줄이 없거나 조회가 실패하면 아래 행대로. 수집 경로가 죽었으면 `hold`가 우선 — 지표가 안 긁히는 동안 세대 1이 학습 도중 죽으면 「진행 없음」으로 잘못 볼 수 있어서다. 12/04 운영 Loki · Mimir에 같은 조회로 확인: `09c20382` 세대 1 = 코드 오류, 정상 종료 · 스트래글러 이전 작업 = 해당 없음 |
| `job_failed` | 그 작업 · 세대의 Pod가 최근 10분 안에 쫓겨남(`Evicted`), 그 노드는 디스크 · 메모리 압박 없음 | `infra` | `restart_in_place` | 0.8 | 2026-11-30 GPU-191. 쫓겨난 Pod는 **로그에 원인 줄이 없고**(`No space left`가 안 찍힌다) `kube_pod_completion_time`도 없어 `FailoverPodExit`가 못 본다 → 작업 실패를 판정할 때 Mimir에 묻는다(`kube_pod_status_reason{reason="Evicted"}`, 지금 시각에서 10분 창 — Pod는 곧 지워진다). `node` = 쫓겨난 Pod의 노드(여러 노드면 null), `raw.log_line`은 null. Pod의 한도 초과(체크포인트 볼륨 등)라 다시 띄우면 볼륨이 비워진다(11/30 주입 ⑫: 같은 노드 재시작으로 복구). 메모리 부족 줄이 같이 있으면 위 `refuse`가 우선. 쫓겨난 Pod가 없거나 조회가 실패하면 아래 행대로 |
| `job_failed` | 위와 같은데 그 노드가 같은 10분 안에 `DiskPressure` · `MemoryPressure`였음(또는 압박 조회 실패) | `infra` | `hold` | 0.5 | 같은 노드에 다시 띄우면 또 쫓겨난다. 컨트롤러는 `source: pod` 사건을 옛 노드 고정 재시작으로만 처리해(K8s `recovery/policy.py`) 다른 노드로 보내지 못한다 → 사람이 본다. 옮기게 하려면 컨트롤러 변경이 필요하다(한송이와 협의). **이 경우는 실제로 본 적이 없다**(단위 테스트만) |
| `job_failed` | 그 작업 · 세대의 Pod가 최근 10분 안에 있던 노드가 **재조정 권고를 받았고 cordon됨**(`spot_rebalance_recommendation_timestamp_seconds` + `kube_node_spec_unschedulable` == 1). 메모리 부족 · 쫓겨남이 아닐 때만 묻는다 | `infra` | `restart_in_place` | 0.8 | 2026-12-01(GPU-219). 관리형 노드그룹은 재조정 권고를 보고 대체 노드를 띄운 뒤 그 노드를 cordon하고 비운다. Pod가 노드 NotReady보다 먼저 죽어 노드 소실로 묶이지 못하고 `app`으로 나갔다(11/30 팀 시험 기록 #12). 원인만 바로잡고 조치는 그대로다. 그 노드를 `node`에 싣는다(여럿이면 비움). 권고만으로는 보지 않는다(권고는 노드가 내려갈 때까지 몇 시간도 남는다), cordon만으로도 보지 않는다(사람 · 고장 격리도 cordon한다). `pod_exit`에는 적용하지 않는다(그 Pod의 노드가 사건에 실려 원인 노드와 어긋난다). **실제 권고로는 본 적이 없다**(단위 테스트 + 11/30 이력에 cordon 조건만 대입) |
| `job_failed` | 관리 클러스터 JobSet이 실패로 끝남, 의도된 종료 아님 | `app` | `restart_in_place` | 0.6 | **작업 · 세대마다 1건.** `pod_exit`와 같은 일을 다른 곳에서 본다: JobSet이 Failed가 되면 MultiKueue가 EKS 쪽 JobSet을 바로 지워 죽은 Pod가 약 14초만 보이고, 수집 15초에 한 번도 안 잡히면 `pod_exit`가 안 온다(11/25 주입에서 워커 `kill -9`를 놓침). 관리 클러스터 JobSet은 Failed로 남아 놓치지 않는다. `node`는 trainer 로그에서 찾는다(2026-11-26 GPU-288, 1절 표): 랭크마다 Pod가 따로 `torchrun`을 돌려 **죽은 Pod의 로그에만** `failed (exitcode: N)` 줄이 남는다. 여러 Pod에 줄이 있으면(전 랭크가 코드 오류로 같이 죽음) 가장 먼저 찍힌 줄의 노드다 — 「먼저 죽은 노드」이지 「원인 노드」라는 뜻은 아니다. 못 찾으면 null. `raw.exit_code`는 채우지 않는다(로그의 `-9`는 시그널 번호라 컨테이너 종료 코드 137과 뜻이 다르다). 같은 (job_id, generation)에 `pod_exit` 사건과 겹치면 먼저 낸 쪽만 사건 |

### 3.4 학습 멈춤 (2026-12-08, GPU-284)

랭크 사이 통신이 조용히 막히면 프로세스는 살아 있는데 step만 멈춘다. PyTorch가 약 10분 뒤 스스로 죽어야 Pod 종료 신호가 와서, 주입 → 발행이 약 10분 40초였다(시험 기록 #22 · #61). 죽기를 기다리지 않고 「step이 90초째 안 오른다」를 신호로 받는다. **조치는 그대로다**: 10분 뒤 죽었을 때와 같은 재시작을 약 8분 앞당길 뿐이다(사용자 결정 12/08).

| 신호 | 조건 | category | suggested_action | confidence | 비고 |
|---|---|---|---|---|---|
| `stall` | 그 작업 · 세대의 어느 랭크도 step이 90초째 안 오름. trainer 지표는 계속 들어온다 | `app` | `restart_in_place` | 0.6 | **작업 · 세대마다 1건.** 사건 모양은 작업 실패(`job_failed`)와 같다: `source: pod` · `job_id` · `generation` 있음 · `node` null. 스키마 · 복구 컨트롤러 변경 없음(컨트롤러는 `source: pod`를 옛 노드 우선 재시작으로 처리한다). 구분은 `dedup_key`의 코드 `stall`(`eks-a/3f9a1c2e/g3|stall|…`)과 `raw.metric: train_current_step`. 원인(`category`)은 정하지 못한다 — `app`은 「GPU · 노드 고장으로 보지 않는다」는 뜻이다 |

**알람 룰 `FailoverTrainingStalled`**(`rules/failover.yml`)의 조건(전부):

- 최근 90초 창의 step 표본이 모든 랭크에서 전부 같은 값이고 그 상태가 15초 이어진다 → 마지막으로 오른 뒤 90초에 운다
- step > 0
- 그 창에 모든 랭크의 표본이 5개 이상 들어왔다. 사이트 장애 · 노드 종료 · Pod 종료로 지표가 끊긴 것은 멈춤이 아니다(끊긴 뒤 5분 동안 마지막 값이 남아 보이는 것을 거른다)
- 멈추기 전 5분 동안 step이 3번 이상 올랐다. 첫 step 근처의 느린 구간을 뺀다. 이 조건 때문에 멈춘 지 약 6분 30초가 지나면 알람이 꺼진다
- 그 90초 내내 모든 랭크가 `train` 단계였다(`train_stage{stage="train"}`, 2026-12-14 GPU-418). eval · export · busy처럼 step이 안 오르는 게 정상인 단계는 멈춤이 아니다 — 12/11 시험에서 학습 중간에 150초 쉬는 코드가 멀쩡한 학습을 재시작시켰다. 단계는 학습 코드가 직접 알린다(Data v1.28.0). 단계 지표가 없는 작업은 이 신호가 나가지 않고 Pod 종료 신호(약 10분 뒤)로 잡힌다. `train`이 아닌 단계에서 진짜로 멈춘 경우는 사람용 알람 `TrainingStageLong`(30분, MON-STD-39)이 알린다. `train`으로 돌아온 뒤에도 멈춰 있으면 돌아온 지 약 2분 뒤에 울리고, 그때 `event_ts`는 step이 멈춘 시각이 아니라 돌아온 뒤의 시각이다

GPU 사용률 · 송신량(5.3절 `training:silent_stall`)은 조건에 넣지 않았다. 없어도 아래 이력에서 잘못 걸린 것이 없고, 넣으면 통신 지연처럼 「아주 느리게 도는」 경우(step 하나에 4 ~ 11분)를 놓친다.

**분류기가 내지 않는 경우**(`pipeline.py` `_stall`):

| 조건 | 결과 |
|---|---|
| 그 작업 · 세대에 `job.fenced` · `job.cancelled`가 왔다 | 버림 (`intended`) |
| 더 새 세대가 있다 | 버림 (`stale_generation`) |
| 그 세대에 이미 사건을 냈다(종료 · Xid · 노드 소실 등) | 버림 (`absorbed`). 멈춤은 그 장애의 한 모습이다 |
| 그 세대의 종료 신호가 판정을 기다리는 중이다(4절의 30초) | 버림 (`absorbed`). 메모리 부족 · 코드 오류는 종료 신호 쪽만 안다 |
| `job.lifecycle`을 못 읽는다 · 수집 경로가 죽었다 | `hold`로 낸다 |
| 같은 멈춤의 알람이 다시 왔다(1분마다) | 버림 (`duplicate`) |

멈춤 사건을 낸 뒤에는 그 세대가 「원인 사건을 낸 세대」가 된다(4절): 컨트롤러가 작업을 내리며 생기는 `pod_exit` · `job_failed`는 새 사건이 아니다. 다시 띄운 세대가 또 멈추면 새 사건이고, 횟수는 컨트롤러가 센다(연속 3회).

**이력 대입(2026-11-23 ~ 12-08, 작업 · 세대 199개)**: 11번 걸렸고 전부 통신 주입이다(버리기 6 · 손실 30% 2 · 지연 + 손실 2 · 코어 덤프를 끄기 전의 끊기 1). 마지막으로 step이 오른 뒤 90초에 걸린다(주입 뒤 약 1분 40초). 그 밖에 step이 30초 넘게 멈춘 것은 지표가 끊긴 꼬리 11건(조건 3이 거른다)과 한 작업의 step 2 → 3 구간(조건 4가 거른다)뿐이었다. 체크포인트 저장으로 30초 넘게 멈춘 적은 없다.

**알고 있는 한계**

- 살아 있는 작업을 `source: pod` 사건으로 컨트롤러가 실제로 내리고 다시 띄우는지는 EKS에서 확인 전이다(8절). Xid 43(시험 기록 #21)에서 살아 있는 작업이 재시작된 적은 있으나 `source`가 달랐다
- 같은 노드에 다시 띄우므로 원인이 그 노드 · 그 구간의 통신이면 새 세대도 멈춘다 → 사건이 다시 나가고 3회 뒤 컨트롤러가 HOLD한다. 지금(10분 뒤 재시작)도 결과는 같고 시점만 빠르다
- 이력의 작업은 거의 전부 같은 학습(SmolLM2)이다. step 하나가 원래 90초를 넘는 학습에서는 잘못 걸린다 → 그런 학습을 올리기 전에 이 알람을 먼저 본다
- 멈춤 사건이 HOLD로 끝난 뒤 프로세스가 스스로 죽으면 그 종료는 사건으로 나가지 않는다(위 「원인 사건을 낸 세대」)
- trainer는 사용자 코드라 step 값을 꾸밀 수 있다. 영향은 자기 작업의 재시작이고 컨트롤러가 횟수로 막는다

## 4. 의도된 종료 거르기

펜싱 · 사용자 중단으로 지워진 Pod도 종료 코드를 남긴다. 펜싱 STOP을 뜻하던 종료 코드 75는 없어졌고(ADR-43, trainer GPU-244), 남는 코드는 1 · 143 · 137이라 숫자로는 장애와 구분할 수 없다. 그래서 Kafka `job.lifecycle`로 구분한다.

- 분류기는 `job.lifecycle`을 직접 읽어 두 가지를 기억한다.
  - (job_id, generation)별로 `job.fenced` · `job.cancelled`가 왔는가
  - 작업별 최신 세대(`job.submitted` · `job.resumed` 등에서 본 가장 큰 generation)
- **`job.failed`는 의도된 종료로 보지 않는다.** 장애로 JobSet이 먼저 Failed가 되면 그 세대의 끝 사건은 `job.failed` 하나뿐이라, 이것을 거르면 진짜 장애가 가려진다.
- `pod_exit` · `job_failed` 신호는 **신호 발생 시각(`event_ts`) + 30초(임시값)** 까지 기다렸다가 판정한다. 알람이 이미 30초 넘게 늦게 왔으면 바로 판정한다. 기다리는 동안 웹훅 응답은 `deferred`이고, 1초마다 도는 타이머가 기한이 된 신호를 판정한다.

기한이 되면 위에서부터 본다.

| 확인 | 결과 |
|---|---|
| `job_id` · `generation`을 못 찾음 | `hold`로 낸다 (어느 작업인지 몰라 확인할 수 없음) |
| 같은 (job_id, generation)의 `job.fenced` · `job.cancelled`를 봄 | 버림 (`intended`) |
| 신호의 generation < 그 작업의 최신 세대 | 버림 (`stale_generation`, 옛 세대의 뒤늦은 종료) |
| 같은 (job_id, generation)에 원인 사건을 이미 냄 | 버림 (`absorbed`) |
| 같은 (job_id, generation)에 다른 종류의 종료 사건(`pod_exit` ↔ `job_failed`)을 이미 냄 | 버림 (`absorbed`) |
| 같은 (job_id, generation)에 **같은 action**의 종료 사건을 이미 냄 (한 작업의 랭크들이 같이 죽어 Pod마다 신호가 온 경우) | 버림 (`absorbed`, 2026-12-01 GPU-220). 판정까지 한 뒤에 본다. action이 다르면 낸다 — 한 랭크는 메모리 부족(`refuse`), 다른 랭크는 그 여파(`restart_in_place`)일 때 `refuse`가 묻히면 안 된다. `hold`로 낸 것은 사건으로 기억하지 않아 다음 랭크를 따로 판정한다. 버린 Pod는 `correlated`에 싣지 않고 분류기 로그 `exit.absorbed`에만 남는다 |
| 그 작업 · 세대의 노드 중 Ready가 아닌 노드가 있음(1절 표, Mimir 조회) | 내지 않고 **신호 발생 시각 + 120초**까지 더 기다린다. 그 사이 `node_lost` 사건이 나가면 거기에 묶인다(아래). 120초에 다시 물어 여전히 Ready가 아니면 `hold`, 돌아왔으면 아래 행으로 간다 |
| `job.lifecycle` 읽기가 끊겨 있음 | `hold`로 낸다 (확인할 수 없음) |
| 위에 해당 없음 | 3.3절 `pod_exit`(또는 `job_failed`) 행으로 낸다 |

**원인 사건에 묶기.** 한 고장으로 다른 랭크가 줄줄이 죽을 때 `restart_in_place`가 따로 나가지 않게 한다.

- 원인 사건 = `xid` · `spot` · `site` · `node_lost` 신호로 낸 이벤트 중 action이 `hold` · `none`이 아닌 것. Xid 63처럼 기록만 하는 사건은 원인으로 치지 않는다(그 뒤의 Pod 종료는 따로 판정해야 함).
- 원인 사건을 낼 때 같은 (job_id, generation)의 `pod_exit`가 기다리고 있으면 그 이벤트의 `correlated`에 넣고 대기에서 뺀다.
- 원인 사건을 낸 뒤에 오는 같은 (job_id, generation)의 `pod_exit` · `job_failed`도 버린다. 그 세대는 이미 복구 대상이라 새 사건이 아니다.
- **노드가 죽을 때**(GPU-220): `node_lost` 알람은 마지막 Ready 샘플 뒤 약 55초에 오고(수집 15초 + `for` 15초 + 평가 지연 15초), 그 작업의 종료 신호는 30초 대기 뒤에 먼저 판정된다. 그대로 내면 `restart_in_place`가 먼저 나가 컨트롤러가 죽은 노드에 다시 제출한다(11/26 노드 종료 시험 두 번, 새 세대가 rendezvous 시간 초과로 실패). 그래서 판정할 때 노드 상태를 묻고(위 표), 죽는 중이면 `node_lost` 사건을 기다려 `isolate_migrate` 1건으로 낸다. 종료 신호는 그 사건의 `correlated`에 들어간다.
- `site` 사건도 작업마다 원인 사건으로 기억한다. 다만 클러스터가 안 보이는 상황이라 그 클러스터의 `pod_exit` 알람은 보통 오지 않는다.

**알아 둘 것**

- 감시기는 JobSet 삭제를 보는 순간 발행하므로 보통 Pod 종료보다 먼저 온다. 감시기가 재연결 중이면 늦을 수 있어 대기 시간을 둔다.
- 30초는 분류기 · 복구 컨트롤러를 연결한 E2E에서 실제 간격을 재서 고친다.
- 노드가 예고 없이 끊기면 쿠버네티스가 NotReady로 바꾸기까지 수십 초가 걸린다. 그 전에 판정되는 종료 신호(다른 노드의 랭크가 먼저 죽은 경우)는 노드 상태를 물어도 Ready로 보여 묶지 못하고 `restart_in_place`로 나간다. 인스턴스 종료는 약 25초 안에 NotReady가 보였다(11/26). 예고 없는 끊김은 노드 종료 주입에서 실측한 뒤 대기 시간을 늘릴지 정한다.
- 기다리는 신호는 메모리에만 있다. 그 사이 분류기가 재시작하거나 대장이 바뀌면 사라지고, 알람이 아직 켜져 있어 Alertmanager가 다시 보내야 판정된다.

## 5. 표에 없는 신호

`rules.py`가 맞추지 못한 신호는 함수 `unmatched()` 하나로 모인다. 지금은 `hold` 이벤트를 내고 카운터 `classifier_unmatched_total`과 로그 줄을 남긴다.
모델은 이 자리가 아니라 Pod 종료 사건에 붙였다(5.1 ~ 5.4절): Pod 종료는 표에서 항상 `app` · 재시작으로 맞춰져 이 함수에 오지 않는다.

**로그 줄 정규화 (ADR-45, GPU-191)**: 모델에 넣기 전 로그 줄은 `classifier/normalize.py`의 `normalize()` 하나를 거친다. 학습 스크립트도 이 함수를 가져다 쓴다(학습 · 추론 전처리가 어긋나지 않게). 모델에 보내는 줄(5.1절)이 이 함수를 거친다.

| | 값 |
|---|---|
| 자리표시자로 바꿈 | 시각 `<TS>` · 노드 · Pod 이름 `<HOST>` · 작업 ID `<JOB>` · `<PID>` · `<RANK>` · 메모리 주소 `<ADDR>` · `<PCI>` · `<MAC>` · `<IP>` · `<PORT>` · `<UUID>` · 메모리 크기 `<SIZE>` · 이름이 붙은 일련번호 · trainer 진행 줄의 step 수 `<SEQ>` · 걸린 시간 `<DUR>` |
| 남김 | 종료 코드 · 시그널 · Xid 번호 · 버전 · 오류 클래스 이름 · 소스 줄 번호 · 이름을 모르는 그 밖의 숫자 전부 |

이름을 아는 패턴만 바꾼다. 패턴은 Loki 실제 줄(2026-11-21 ~ 11-26)로 잡았고, Xid 줄만 NVIDIA 문서 형식 기준이다(실제 줄 없음, GPU-218).

### 5.1 모델에 묻는다 (ADR-45, GPU-191, 2026-12-07 · 조치 연결은 5.4절)

Pod 종료 · 작업 실패 신호를 받으면 분류기는 모델 서버(`classifier-model/`, Deployment `classifier-model`)에 원인을 묻는다. 12/07에는 발행한 뒤에 묻고 답을 기록만 했고, 12/08부터는 발행 전에 묻고 그 답으로 조치를 정한다(5.4절). 이 절은 무엇을 어떻게 묻는지다.

| | 값 |
|---|---|
| 모델 | ModernBERT-base 미세조정. 로그 한 줄 → 원인 `app` · `infra` · `network`, 평범한 줄 `none`, 원인이 아닌 줄 `symptom`(12/07 v3부터). 가중치는 릴리스 `classifier-model-<작업 ID>`에 첨부하고 이미지 빌드 때 받는다 |
| 보내는 줄 | 그 작업 · 세대의 학습 Pod(컨테이너 전부) 로그에서 신호 시각 앞 10분 ~ 뒤 1분의 끝 400줄을 읽어(줄마다 2,000자까지만 — Loki가 잘라서 준다. 사용자 코드가 찍는 아주 긴 줄로 분류기 메모리가 차지 않게) `normalize()`를 거쳐 같은 줄은 한 번만 남기고, 그 끝 60줄을 보낸다(12/08: 끝 60줄만 읽으면 랭크마다 같은 `torchrun` 종료 요약으로 다 차서 원인 줄이 빠졌다) |
| 작업 하나의 답 | 원인이라고 답한 줄 중 확신이 가장 높은 것. 평범한 줄 · 증상 줄 · 확신 0.6 미만은 고르지 않는다. 고를 줄이 없으면 `none`(= 모델은 원인을 모른다) |
| 남는 것 | 로그 `model.verdict`(`model_category` · `confidence` · `line` · `model` · `ask_seconds`) · 실패는 `classifier_model_failed_total`과 로그 `model.failed`. 사건에 쓴 결과는 5.4절 |
| 판정 밖에서 묻는다 | 큐(100건)에 넣고 별도 스레드 2개가 Loki 조회(3초) · 모델 요청(30초)을 한다. 실패하면 「답 없음」으로 기억하고 사건은 표대로 나간다. 모델 요청은 5초였는데 실제 작업의 50줄에 9.5초가 걸려 실제 사건마다 시간 초과였다(12/07 주입 3건). 걸린 시간은 `ask_seconds`로 남긴다. 발행이 답을 기다리는 한도는 따로 있다(5.4절, 20초) |
| 끄기 | `MODEL_URL` 또는 `LOKI_URL`이 없으면 묻지 않고 전부 표대로 낸다(kind에는 모델 서버가 없다) |
| 모델 바꾸기 | `classifier-model/tools/export_model.py` → 새 릴리스에 첨부 → `classifier-model/Dockerfile`의 `MODEL_RELEASE` · 체크섬 → 새 이미지가 나온 뒤 `deploy/monitoring-cluster/classifier/model.yaml`의 태그를 손으로 올린다(배포 봇 없음) |

**모델 판 (가중치 릴리스)**

| 판 | 학습 | 줄 단위 | 실제 작업 6개(12/03 ~ 12/04의 로그를 운영 Loki에서 읽음) |
|---|---|---|---|
| `classifier-model-ac594608` | 12/04, 2,431줄 · 답 4가지 | 253/262 | 3개 오답: 워커 강제 종료 → `network`(살아 있던 랭크의 `Connection closed by remote peer`), 통신 손실 30% → `app`(종료 요약 줄), S3 403 → `app` |
| `classifier-model-a3f82561` | 12/07, 2,941줄 · 답 5가지(`symptom` 추가, 운영 Loki 실제 줄 포함) · 5 epoch | 482/501 | 4개 정답(S3 403 → `infra` 0.99 · 코드 오류 2건 → `app` · 정상 → `none`). 강제 종료 · 통신 손실은 원인 줄이 없어 `none`(0.43으로 고른 답은 0.6 기준으로 버림) |

두 판의 줄 단위 값은 평가 묶음이 달라 서로 비교하지 않는다. 데이터 만드는 법과 출처는 Confluence 「분류기 AI 모델(ADR-45) 데이터 출처 정리」(44171343).

**모델이 못 보는 것**: 원인 줄이 남지 않는 장애(워커 강제 종료 · 통신 손실)는 줄만으로는 가를 수 없어 답이 `none`이다 → 5.2절의 단서로 보완한다.

### 5.2 줄 밖의 단서도 같이 기록한다 (GPU-191, 2026-12-07)

원인 줄이 남지 않는 장애(워커 강제 종료 · 통신 손실)는 모델이 `none`으로 답한다. 이런 장애는 로그 줄이 아니라 **랭크들이 어떻게 죽었는지**로 갈린다. 모델의 답 옆에 이 단서로 본 답(`clue`)도 같이 구한다. 조치를 정할 때 모델의 답과 맞춰 본다(5.4절).

| `clue` | 조건 | 실측(원인을 아는 주입 작업 31개, 11/23 ~ 12/04) |
|---|---|---|
| `killed` | 랭크 종료 코드에 -9가 있다 | 워커 강제 종료 9건 전부. 다른 원인에서는 0건 |
| `network` | 두 랭크 이상이 전부 -6이고, step이 300초 넘게 안 오른 구간이 있고 죽었다(「마지막으로 오른 뒤」가 아니라 가장 긴 구간 — 죽는 순간 step이 한 칸 올라 4초로 읽힌 일이 있었다, 12/07) | 통신 버리기 2건 · 손실 30% 1건 전부(멈춘 시간 589 ~ 889초). 강제 종료는 1 ~ 28초 |
| `exception` | 전부 1 | 코드 오류 5건 · GPU 메모리 부족 1건 · 학습 중 Xid 2건 — 프로그램이 스스로 예외로 죽은 경우다. 원인은 모델(줄)과 룰(Xid · 메모리)이 가른다 |
| `unknown` | 그 밖 | 종료 요약 줄이 없는 것(디스크 · 컨테이너 메모리 부족 · 노드 종료 — 룰 몫) · 한 랭크만 -6(통신 끊기 3건 — 한 랭크가 스스로 abort한 것과 모양이 같아 못 가른다) |

- 종료 코드 = torchrun의 `failed (exitcode: N)` 줄(랭크는 Pod 이름 끝 번호), 멈춘 시간 = 사이드카의 `progress.sent` 줄(30초마다, step과 시각)로 잰다. 둘 다 Loki에서 읽는다
- 남는 곳: `model.verdict` 로그의 `clue` · `exit_codes` · `stalled_seconds`, 지표 `classifier_model_verdicts_total{rule, model, clue}`
- 단서 조회가 실패하면 `unknown`으로 두고 모델의 답은 그대로 쓴다
- 규칙을 만든 데이터와 확인한 데이터가 같다(31건). 통신 장애는 3건뿐이다 → 이번 주 R 시나리오의 실제 장애로 다시 본다

**조치에 연결할 때의 방침(사용자 결정 12/07, 구현은 5.4절)**: 모델 · 단서가 모르거나 서로 엇갈리면 **보류가 아니라 지금처럼 재시작**한다. 재시작보다 나은 조치가 확실할 때만 바꾼다 — 통신 장애면 다른 노드로, 재시작해도 안 풀리는 플랫폼 · 코드 문제면 재시작하지 않고 알린다. 목적은 헛된 재시작(작업당 3회 한도)을 줄이는 것이다.

### 5.3 조용히 멈춘 학습 — 기록용 룰 (GPU-191, 2026-12-07)

통신이 조용히 막히면(패킷 버리기 · 큰 손실) Pod는 죽지 않고 랭크들이 서로를 기다리며 멈춘다. 약 10분 뒤 NCCL이 시간 초과로 스스로 죽어야 Pod 종료 신호가 오고 복구가 시작된다. 지연 + 손실처럼 아예 안 죽는 경우는 복구가 걸리지 않는다. 이 구간을 줄이는 신호를 만들기 전에, 조건이 실제로 언제 걸리는지부터 기록한다.

- **모델로는 못 본다**: 멈춘 동안 학습 로그에 한 줄도 안 찍힌다(통신 주입 4건 확인). 지표로 본다
- **레코딩 룰 `training:silent_stall`**(`rules/training.yml`, 값 1 = 걸림): step이 2분 동안 안 오름 + 그 작업의 노드가 둘 이상 + 그 노드들의 GPU 사용률이 전부 90 이상 + 송신량이 전부 1 MB/s 미만

| 지표 | 정상 학습 | 통신이 막힌 뒤 2분 |
|---|---|---|
| 노드 송신량 | 약 470 MB/s (지연 주입 작업은 180) | 0.01 ~ 0.7 MB/s |
| GPU 사용률 | 100 | 100 (기다리면서 돈다) |
| step | 오른다 | 멈춤 |

- **이력 대입(11/23 ~ 12/07)**: 통신 주입 5건(버리기 2 · 손실 30% 1 · 지연 100ms + 손실 10% 2)만 걸리고 그 밖에는 0건. 주입 뒤 약 2분에 걸려 죽을 때까지(또는 주입을 풀 때까지) 이어진다. 「step이 3분 안 오름」만 보면 89번 걸린다(작업 시작 · 종료 · 세대 교체) — GPU 사용률과 송신량 조건이 그것을 거른다
- **모르는 것**: 통신 장애가 아닌 이유로 모든 랭크가 GPU 100%로 멈추는 경우가 있는지(표본이 주입 5건뿐) · 어느 노드가 문제인지(양쪽 다 상대가 조용하다고만 본다) · 한 노드에 다른 작업이 같이 돌 때
- **그 뒤**: 이 기록은 사람용 알람 `TrainingNetworkSuspect`(MON-STD-36)가 본다. 분류기 신호는 이 조건이 아니라 「step이 90초째 안 오름」만으로 따로 만들었다(3.4절, GPU-284) — 조치를 지금과 같은 재시작으로 두면 원인이 통신인지 가를 필요가 없어서다. 다른 노드로 보내는 조치를 붙이게 되면 이 기록이 그 근거가 된다

### 5.4 모델의 답으로 조치를 정한다 (ADR-45, GPU-191, 2026-12-08)

5.1 ~ 5.2절의 기록으로 이틀(12/07 ~ 12/08) 16건을 봤다: 답해야 하는 6건은 줄 고르기를 고친 뒤(v1.72.1) 6/6, 원인 줄이 없는 10건은 전부 `none`, 틀린 답 0건. 표는 재시작으로 냈는데 모델은 원인을 안 실제 사례가 3건 있었다(S3 403 `infra` 0.99 · 학습 도중 `RuntimeError` · `ValueError` `app` 1.00, `docs/measurements/2026-12-08-model-record-injection-2.md` 4절). 사용자 결정(12/08): 모델이 판별하면 그 내용대로 복구한다. 단계 없이 전부 연결하고 켠 채로 넣는다.

**흐름**

1. 종료 신호(`pod_exit` · `job_failed`)를 받는 즉시 그 작업 · 세대를 모델에 묻는다(작업 · 세대마다 한 번, 답은 1시간 기억). 별도 스레드 2개가 Loki 조회 · 모델 요청을 한다
2. 사건을 낼 때(신호 시각 + 30초, 4절) 답을 꺼내 쓴다. 아직 답하는 중이면 **알람을 받은 때부터 20초**까지만 기다린다(`MODEL_WAIT`). 넘으면 표대로 낸다. 못 물었으면(모델 서버가 죽음 · 로그 없음) 기다리지 않는다
3. 「신호 시각 + 30초」가 지나 도착한 신호도 답하는 중이면 같은 한도로 기다린다

**바꾸는 것** (`rules.yaml` `model:`, `rules.py` `modelled()`): 표가 `app` · `restart_in_place`(원인 모름 → 재시작)로 낸 종료 사건만 바꾼다.

| 모델의 답 | 단서(5.2절) | 사건 | 컨트롤러 |
|---|---|---|---|
| `app` | `exception` · `unknown` | `app` · `refuse` | `REJECTED` → 사용자 화면(코드 오류 룰과 같은 길) |
| `infra` | `exception` · `unknown` | `infra` · `hold` | HOLD → Slack `RecoveryHold` |
| `network` | `exception` · `unknown` · `network` | `network` · `restart_in_place` | 같은 자리 재시작(아래) |
| `none` · `symptom` | `network` | `network` · `restart_in_place` (`confidence` 0.6) | 같음 |
| 그 밖: 모델이 모름 · 단서와 엇갈림(`killed`, 또는 `network`인데 모델은 `app` · `infra`) · 답 없음 | | 표 그대로 `app` · `restart_in_place` | |

- `confidence`는 모델의 값, `raw.log_line`은 모델이 고른 줄의 원본(정규화 전)이다
- **안 바꾸는 것**: 표가 원인을 정한 것(메모리 부족 · 코드 오류 · 쫓겨남 · 재조정) · 확인하지 못해 `hold`로 낮춘 것(`job.lifecycle`을 못 읽음 · 노드가 죽는 중) · 원인 사건에 묶이는 종료(4절) · HOLD 증거 재조회(9절)
- **한 세대에 판정 하나**: 이미 표대로 재시작을 낸 세대는 늦게 온 답으로 뒤집지 않는다. 모델이 정한 사건은 `hold`여도 기억해서, 같은 세대의 다른 랭크 · 작업 실패 신호가 사건을 또 내지 않는다(분류기가 다시 뜨면 이 기억 중 `hold`는 사라진다 — 7절)
- **통신은 `category`만 바꾼다**: 컨트롤러(`recovery/policy.py`)는 `source: pod` 사건의 조치를 같은 자리 재시작으로 바꾸므로 분류기가 이전 조치를 실어도 소용없다. 어느 노드를 뺄지도 모른다(통신 버리기는 두 랭크가 같이 죽는다). 다른 노드로 보내려면 컨트롤러 정책이 바뀌어야 한다(한송이와 협의 전)

**남는 것**

| | |
|---|---|
| 로그 `model.verdict` | 답이 왔을 때: `job_id` · `generation` · `model_category` · `confidence` · `line` · `clue` · `exit_codes` · `stalled_seconds` · `ask_seconds` |
| 로그 `model.applied` | 사건을 냈을 때: `outcome` · `event_id` · 표의 판정 · 낸 판정 · 모델의 답 |
| 지표 `classifier_model_applied_total{outcome}` | `applied`(답으로 바꿈) · `unchanged`(답은 있었으나 표대로) · `late`(낼 때까지 답이 안 옴) · `failed`(못 물음). `late`가 많으면 `MODEL_WAIT`와 모델 요청 시간을 본다 |
| 지표 `classifier_model_verdicts_total{rule, model, clue}` | 답이 있는 채로 낸 사건 |

**끄기**: `MODEL_URL`을 빼면 묻지 않고 전부 표대로 낸다(Gitops 분류기 Deployment).

**아직 모르는 것**
- 실제 장애에서 답이 제때 오는 비율(알람이 원인 뒤 15 ~ 25초에 도착하고 요청은 1 ~ 20초 걸렸다 — `late` 지표로 본다)
- 모델이 `app` · `infra`로 틀리면 재시작 없이 끝난다(근거는 주입 16건). 틀린 사례가 나오면 `rules.yaml`의 해당 줄을 빼거나 확신 기준(`MIN_CONFIDENCE` 0.6)을 올린다
- kind에는 모델 서버가 없다 → 이 길은 단위 테스트와 운영의 실제 사건으로만 확인된다

## 6. 발행

- **검증 먼저.** v1 스키마를 통과하지 못한 이벤트는 발행하지 않고 로그와 카운터 `classifier_events_invalid_total`만 남긴다. 복구 컨트롤러는 형식이 깨진 메시지를 받으면 멈춘다.
- **봉투.** 수집기 · 감시기와 같은 형식(Data 레포 `collector/collector/envelope.py`)이다. 컨트롤러는 `payload`를 읽는다.

| 봉투 필드 | 값 |
|---|---|
| `event_id` | payload의 `event_id`와 같은 값 (= trace-id) |
| `schema_version` | 정수 `1` (payload 안의 `schema_version`은 문자열 `"1"`) |
| `type` | `fault.reclassified`(같은 `dedup_key`로 action이 바뀜. `hold`로 바뀌는 재판정은 내지 않는다 — `fault-event.md` 2.1절) · `fault.held`(처음부터 `hold`) · `fault.detected`(그 밖) |
| `occurred_at` | 분류기 판정 시각 (ADR-15) |
| `source` | `classifier` |
| `cluster` · `node` · `job_id` · `generation` | payload와 같은 값 |
| `payload` | v1 장애 이벤트 |

- 파티션 키는 `node`(site는 `cluster`), 헤더 `rule_version`은 `rules.yaml`의 git SHA 앞 7자.
- 프로듀서 설정은 감시기와 같다: `acks=all` · `enable.idempotence=true`.

### 6.1 trace (2026-11-30, GPU-325)

발행에 성공한 사건 1건마다 trace 1개를 Tempo로 보낸다. trace-id는 사건의 `event_id`다. 감지와 분류에 각각 몇 초가 걸렸는지가 사건마다 남는다.

| span | 시작 → 끝 | 무엇이 들어 있나 | 속성 |
|---|---|---|---|
| `gpu.fault` (뿌리) | 원본 신호 시각(`ts`) → 발행 완료 | 사건 전체. span-id가 사건 `traceparent`의 parent-id라서, 받는 쪽이 `traceparent`를 부모로 span을 내면 이 아래에 달린다 | `cluster` · `node` · `job_id` · `generation` · `source` · `category` · `suggested_action` · `dedup_key` · `alert` · `type` |
| `detect` | 원본 신호 시각 → 분류기가 그 알람을 처음 받은 시각 | 수집 + 룰 평가 + Alertmanager | `alert` |
| `classify` | 처음 받은 시각 → 발행 완료 | 대기(Pod 종료 30초 · 노드 사건 대기) + Mimir · Loki 조회 + 판정 + Kafka | `correlated`(묶은 신호 수) · `waited`(대기했는가) |

- **안 내는 것**: 중복 · 흡수 · 무시 · 의도된 종료로 버린 알람. 사건이 안 나갔으면 trace도 없다. 사이트 장애처럼 알람 1건이 사건 여러 건이 되면 trace도 사건마다 하나다
- **처음 받은 시각**: 대기 중에 Alertmanager가 같은 알람을 다시 보내도 바꾸지 않는다. Kafka 전달 실패로 다시 받은 알람은 다시 받은 시각이 된다
- **보내는 방법**: OTLP/HTTP JSON을 `OTLP_ENDPOINT`(운영 `http://tempo-distributor.monitoring.svc:4318`)의 `/v1/traces`로 직접 보낸다. OpenTelemetry SDK는 쓰지 않는다 — trace-id와 뿌리 span-id가 이미 정해진 값이고 시작 시각이 과거라서다
- **판정을 막지 않는다**: 발행이 끝난 뒤 큐(100건)에 넣고 별도 스레드가 보낸다(제한 3초). 큐가 찼거나 전송이 실패하면 버리고 `classifier_trace_export_failed_total`과 로그 `trace.export_failed`만 남긴다. 다시 보내지 않는다
- **끄기**: `OTLP_ENDPOINT`가 없으면 아무것도 안 한다(로컬 · 테스트 · kind)
- 복구 컨트롤러 · relocator는 아직 span을 내지 않는다(요청함). 그 전까지 trace에는 분류기 구간만 있다

## 7. 상태와 재시작

- 중복 제거 창과 의도된 종료 표는 메모리에 둔다. **대장이 될 때 Kafka에서 다시 만든다**: `gpu.fault` 최근 1시간, `job.lifecycle` 최근 24시간. 컨슈머 그룹 없이 시각으로 위치를 잡아 읽으므로 수집기(`data-collector`)와 무관하다.
- `gpu.fault`는 대장이 될 때 한 번만 읽는다(처리하는 쪽은 대장 하나라 그 뒤로는 내가 낸 것을 내가 기억한다). `job.lifecycle`은 따라잡은 뒤 계속 이어 읽고, 5초마다 브로커에 물어 읽을 수 있는 상태인지 확인한다. 못 읽는 동안의 `pod_exit`는 `hold`로 나간다(4절).
- 복원이 끝나야 웹훅을 처리한다(그 전에는 503). 복원에 실패하면(브로커 접속 불가 · 30초 안에 못 따라잡음) 프로세스를 끝내 쿠버네티스가 다시 띄우게 두고, 그동안 다른 쪽이 대장을 잡는다. 기억 없이 받으면 같은 사건을 또 내기 때문이다.
- 오프셋을 커밋하지 않는다. 구현: `classifier/classifier/kafka_reader.py`.
- 이유: 컨트롤러는 `event_id`로만 중복을 거른다. 분류기가 재시작한 뒤 Alertmanager가 같은 알람을 다시 보내면, 창을 잊은 분류기는 같은 사건을 새 이벤트로 낸다.
- 복제본은 2개이고 처리는 대장 하나만 한다(7.1절). 둘이 각자 처리하면 중복 제거 기억이 따로라 같은 사건이 두 번 나간다.
- 토픽 보존 기간(브로커 기본 7일, 실제 값은 김현수 확인 중)이 24시간보다 짧으면 복원 범위를 줄인다.

### 7.1 대장 선출 (2026-11-23, GPU-227)

Pod 2개가 서로 다른 노드에 뜨고, 쿠버네티스 Lease `classifier`를 잡은 쪽(대장)만 알람을 처리한다. 구현 `classifier/classifier/lease.py`, 규칙은 client-go의 leader election과 같다.

| 항목 | 값 | 뜻 |
|---|---|---|
| 갱신 주기 | 2초 | 대장이 Lease의 `renewTime`을 고쳐 쓴다 |
| 내려놓는 기한 | 10초 | 대장이 이 시간 동안 한 번도 못 쓰면 프로세스를 끝낸다 |
| 만료 | 15초 | 대기 쪽은 Lease 내용이 이 시간 동안 그대로면 가져온다. 내려놓는 기한보다 길어서 옛 대장이 먼저 멈춘다 |

- **대기 쪽도 Ready다.** Alertmanager 웹훅은 Service를 거쳐 두 Pod에 번갈아 오고, 대기 쪽은 받은 요청을 대장에게 그대로 넘겨 대장의 응답을 돌려준다. 대장 주소는 대장이 Lease 어노테이션 `devoops/leader-address`에 적는다. 대장에 못 닿거나 대장이 없으면 503 → Alertmanager가 다시 보낸다
  - 대기 쪽을 Ready 0으로 두지 않은 이유: Ready가 아닌 Pod가 늘 있으면 Deployment 교체가 멈추고 Argo CD가 비정상으로 본다
  - 넘길 주소는 「IP:8080」 형식만 받고(루프백 · 링크 로컬 제외) 리다이렉트는 따라가지 않는다. 넘겨받은 요청은 다시 넘기지 않는다
- **대장이 죽으면** 만료(15초) 뒤 대기 쪽이 Lease를 잡고 위 복원을 한 다음 처리를 시작한다. kind 실측 16~19초(대장 프로세스를 얼림, `scripts/classifier-e2e-kind.sh` 3번 장면). 그 사이 알람은 Alertmanager 재시도와 `repeat_interval` 1분으로 다시 온다
- **넘겨받을 때 잃는 것**은 옛 대장이 들고 있던 「Pod 종료 대기(30초)」 신호뿐이다. 알람이 켜져 있는 동안 다시 와서 판정된다
- **정상 종료(버전 올리기)** 하는 대장은 Lease를 비우고 나간다 → 대기 쪽이 만료를 기다리지 않고 다음 시도(2초)에 잡는다. 교체는 하나씩 한다(`maxSurge 0 · maxUnavailable 1`)
- **멈췄다 돌아온 옛 대장**은 Lease가 남의 것이 된 것을 보고 프로세스를 끝낸다. 기억을 버려야 하기 때문이다(그 사이 새 대장이 낸 것을 모른다)
- Lease는 매니페스트에 없다. Argo CD가 Lease를 관리 대상에서 빼므로 분류기가 직접 만든다(Role `classifier`에 create)
- 지표 `classifier_leader`: 1 = 대장이고 복원이 끝남. 알람 `ClassifierDown`은 이 값이 1인 Pod가 없을 때 운다. 대기 쪽의 `classifier_lifecycle_healthy`는 늘 0이다(읽지 않는다)
- `LEASE_NAME`이 없으면(로컬 실행) 선출 없이 혼자 돌고 시작할 때 복원한다

## 8. 확인 필요

- [x] (나) Xid 64 · 94 · 95 · 119를 NVIDIA 문서 원문과 대조해 3.2절에 추가 (11/25, GPU-225)
- [x] (나) 카탈로그가 바뀐 번호 검토(11/25, GPU-225): 63 `RESET_GPU_DEFERRED`(작업 뒤 리셋) → `none` 유지, 79 `CONTACT_SUPPORT` → `isolate_migrate` 그대로 맞음. 같은 날 T4에서 날 수 있는 나머지 Xid 29개 추가(3.2절)
- [x] dcgm-exporter 지표의 라벨 이름(`node` · `UUID`) 확인 — 11/19 EKS(T4 · 4.8.4)에서 둘 다 그대로 나온다. 수정 없음. (원래 걱정: 다르면 커널 로그 경로와 DCGM 경로의 `dedup_key` 대상이 달라져 같은 Xid가 두 건으로 나간다)
- [x] (나, EKS overlay) KSM `--metric-labels-allowlist`에 `nodes=[topology.kubernetes.io/zone]` 추가 — `deploy/eks`(11/18). kind에서 `az`가 채워지는 것 확인. EKS가 아닌 클러스터는 `az`가 `unknown`
- [x] 분류기용 Alertmanager 라우트(`pipeline=failover`)는 `group_wait` 0초 · `repeat_interval` 1분 — `deploy/monitoring-cluster/values/alertmanager.yaml`(11/18). 기본 4시간이면 분류기가 놓친 알람(재시작으로 사라진 대기 신호 · Kafka 전달 실패)이 다시 오지 않는다. 다시 온 알람은 중복 제거로 걸러진다
- [x] 분류기 실 클러스터 배포와 웹훅 연결(11/18): Gitops `monitoring/onprem/classifier`, Alertmanager 수신자 `classifier`. Xid · Pod 종료만 보낸다
- [x] (나) 사이트 알람을 분류기로 보내기(11/25, GPU-220): 펜싱된 EKS를 룰에서 빼게 된 뒤 AM 라우트 `xid|pod_exit|node_lost|site` + 분류기 `ENABLED_SIGNALS`에 site(Gitops #109)
- [x] (나) 커널 로그 경로 Xid 룰을 실제 줄로 확인(11/30, GPU-218). 진짜 Xid 43 줄(`NVRM: Xid (PCI:0000:00:1e): 43, pid=…, name=python, channel 0x…`)이 룰의 정규식과 맞았고, `FailoverXidKernel` → Alertmanager → 분류기로 가서 `FailoverXidDcgm`과 `gpu.fault` 1건으로 묶였다(커널 로그 쪽이 약 8초 빠름). Xid 1번에 Xid 줄 1개 · 알람 1개라 「줄마다 알람」을 그대로 둔다. 학습 중인 GPU에서는 복구까지 갔다. 원문 · 시각 = `docs/measurements/2026-11-30-fault-injection.md` 8절
- [ ] (나) 위에서 미룬 것: 정규식을 줄 맨 앞에 고정(룰 파일을 고치면 Loki가 다시 뜬다 → 다른 룰 변경과 같이) · Xid 한 번에 줄이 여러 개 찍히는 종류(48 등)는 본 적이 없다
- [x] (나) 두 랭크가 같은 초에 죽으면 Pod 종료 사건이 2건 나간다(11/30 통신 버리기 · 팀원 시험 · 12/01 메모리 부족). 중복 제거 대상이 Pod라서다. 컨트롤러는 세대를 한 번만 올린다 — 2026-12-01 고침(GPU-220): 같은 작업 · 세대에 같은 action의 종료 사건은 1건만 낸다(4절 표). 12/01 18:18 · 18:21 재주입에서 두 랭크가 사건 1건으로 나간 것을 확인(측정 노트 8절)
- [ ] (나, 다음 EKS) 스팟 회수 예고를 실제 주입으로 확인하고 켜기(GPU-219). 출처는 11/27에 정했다: 관리형 노드그룹은 예고 때 노드를 비우기만 하고 쿠버네티스에 스팟 표시를 남기지 않고, IaC · Gitops에 Node Termination Handler · EventBridge도 없다 → GPU 노드 DaemonSet `spot-notice-exporter`가 IMDS를 읽어 지표로 내고 룰 `FailoverSpotNotice`가 알람을 낸다. 가짜 IMDS · kind · promtool로만 검증했다. 남은 것: EKS Pod에서 IMDS가 닿는지(`spot_notice_imds_ok` 1, 런치 템플릿 hop limit 2 전제) → 한송이에게 `source=spot` 사건 모양 확인 → Alertmanager 라우트 + `ENABLED_SIGNALS`에 `spot` → 예고 주입 1건이 2분 안에 `gpu.fault` 1건인지 · 예고 → 발행 몇 초인지 · 예고 뒤 같은 노드의 `node_lost` · 비워지며 죽은 Pod의 종료 신호가 따로 사건이 되지 않는지. 절차 = deploy/README.md 「장애 주입」 ⑨. 알고 두는 것: rebalance 권고는 보지 않는다(권고만으로 EKS가 노드를 비우면 예고 알람보다 Pod 종료가 먼저 온다) · exporter가 IMDS를 못 읽으면 예고를 못 보고 노드가 사라진 뒤 `node_lost`로 잡힌다(exporter 고장을 알리는 룰은 없다)
- [x] (나) `FailoverXidDcgm`이 같은 번호 재발을 못 보던 것(11/24, GPU-221): `DCGM_EXP_XID_ERRORS_COUNT`(Xid 번호별 최근 10분 횟수, 11/23 EKS 주입에서 값 확인)가 1분 전보다 늘었거나 1분 전엔 없었으면 울린다. 창은 dcgm-exporter env로 5분 → 10분. 번호 경로는 횟수 지표가 없을 때를 위해 남겼다(같은 GPU면 알람 하나). **한계**: 앞 Xid가 창에서 빠진 뒤 수집 주기(15초) 안에 같은 번호가 다시 나면(간격 10분 ~ 10분 15초) 빈 순간이 기록되지 않아 못 본다. 수집 주기를 줄여도 exporter 계산 주기(5초)가 남아 0은 안 된다. 빈틈 없이 막는 것은 커널 로그 경로(위 항목, GPU-218 — 줄마다 알람 하나, 11/27에 룰을 넣었고 실제 줄 확인 전)다
- [ ] (나 · 한송이) GPU-221 실측: EKS 학습 중 `dcgmi`로 같은 Xid를 5분 간격 2번 주입 → `gpu.fault` 2건(deploy/README.md 「장애 주입」 ③)
- [x] (나) `FailoverSiteDown`이 일부러 내린 클러스터에도 울리던 것(11/24, GPU-220): EKS OFF 절차가 붙이는 MultiKueueCluster `devoops/fenced=true`를 관리 클러스터 KSM이 지표로 내고(`deploy/manager-cluster/ksm-custom-resources.yaml`), 룰이 펜싱된 클러스터를 뺀다. 대상도 `eks-(a|b|c)`로 좁혔다. Agent 하나만 죽은 경우는 여전히 울린다
- [x] (나) `FailoverSiteDown`이 온프레 회선이 끊길 때도 울리던 것(11/24 15:30 pve4 Wi-Fi 작업, eks-a · b 동시 발화, GPU-220): 모니터링 클러스터 → 1.1.1.1 ping(`probe_success{target_name="internet"}`)이 최근 10분 안에 실패한 적 있으면 울리지 않는다. 온프레 인터넷 · EKS VPN이 같은 회선을 지나기 때문. 그동안 난 진짜 사이트 장애는 못 본다
- [x] (나 · 한송이) `OOMKilled`를 따로 판정할지 — 2026-11-26 확정 · 구현(GPU-222): 컨테이너 `OOMKilled` · trainer 로그의 `CUDA out of memory`는 `refuse`(3.3절). **남은 것**: `CUDA out of memory` 줄 원문과 `OOMKilled` 사유가 실제로 붙는지를 EKS 주입 ⑥으로 확인 · 컨테이너 OOM인데 Pod가 지워져 사유를 못 본 경우(trainer 로그엔 `exitcode: -9`뿐)는 `restart_in_place`로 나간다 → 12/01 주입 ⑥에서 원문 · 사유 확인, 못 본 경우가 실제로 일어나 커널 로그 줄로 잡게 고쳤다(3.3절). 12/01 18:20 재주입으로 확인
- [x] `classifier_lifecycle_healthy == 0`이 이어지면 Slack으로 알리는 룰 — `ClassifierLifecycleUnhealthy`(2분), 분류기가 없거나 안 긁히면 `ClassifierDown`(3분). `deploy/monitoring-cluster/storage/mimir/rules/classifier.yml`(11/19, MON-STD-27). 0인 동안 `pod_exit`는 전부 `hold`이고, 메시지 반영 실패로 0이 되면 재시작 전까지 돌아오지 않는다
- [ ] (나, EKS 테스트) 스트래글러 실측(GPU-296): 학습 중 한 노드에 `nvidia-smi -lgc`로 클럭을 제한 → 3분 뒤 `FailoverStraggler` · 사건의 `straggler_evidence` 값 확인. 이전 비용 C는 12/01 실측(발행 → 재개 약 115초 + 잃은 step 약 130초) 뒤 900 → 300초로 고쳤다. 지속은 12/02에 600 → 180초로 줄였다(8일 · 학습 27개에서 비율 최대 1.06, `docs/measurements/2026-12-02-eks-afternoon.md` 6절). 180초 값으로의 실제 주입은 아직이다. 알고 두는 한계: 랭크가 2개면 중앙값이 두 값의 평균이라 3배 넘게 느려야 1.5를 넘는다 · trainer 지표는 사용자 코드가 내는 값이다(영향은 자기 작업의 이전 1회) · 분류기가 사건을 낸 지 1시간 넘어 재시작하면(Kafka 복원 범위) 아직 느린 작업의 사건이 한 번 더 나갈 수 있다 · `ts`가 느려진 시각이라 감지 시간은 10분 이상으로 찍힌다
- [ ] (나, 다음 EKS) 쫓겨난 Pod 판정을 실제 주입으로 확인(GPU-191): 주입 ⑫(`/ckpt` 채우기)를 다시 해 `gpu.fault`가 `infra` · `node` 채워짐인지. 11/30 데이터로는 조회 함수를 그때 시각으로 다시 돌려 확인했다(⑫ = `infra` · 노드 1개, 강제 종료 · 통신 주입 = 그대로 `app`). 노드 압박으로 쫓겨나는 경우(`hold`)는 주입 수단이 없어 미검증
- [ ] (나) 재조정 권고 판정을 실제로 확인(GPU-219): 먼저 스팟 주입 ⑨ 때 `spot_rebalance_recommendation_timestamp_seconds`가 뜨는지(FIS는 권고도 같이 보낸다). 「권고만 오고 노드그룹이 교체」는 주문할 수 없어 실제로 일어났을 때 `gpu.fault`가 `infra` · 그 노드인지 본다
- [x] (나) 스트래글러 다시 내기를 실제로 확인(GPU-296, 2026-12-03 구현) — 2026-12-04 eks-a 1회(`docs/measurements/2026-12-04-straggler-again-trainingslow-cpu-node.md` 1절): 자리 없음 HOLD(`straggler_capacity_insufficient`) 뒤 첫 사건 + 12분에 재사건이 나갔고(알람이 2분마다 다시 와서 실제 간격은 10 ~ 12분), 컨트롤러 2.26.0(GPU-349)이 재사건을 기존 HOLD에 연결해 자리가 생긴 뒤 25초에 원래 복구 ID로 재개했다. 세대가 오른 뒤에는 다시 내지 않았다. **아래 「한 번 더 울릴 수 있다」는 2.26.0부터 해당 없다**(재사건은 `IGNORED` · `straggler_recheck_linked_to_hold`로 닫히고 새 HOLD를 만들지 않는다). 안 본 것: 재사건 뒤 5분이 지나 자리가 생기는 경우 · 재사건 2번이 지나도록 자리가 없는 경우 · 이전 진행 중의 재사건. 구현 때 적어 둔 것: 주입 뒤 클럭 제한을 풀지 않고 두어 10 · 20분 뒤 사건이 더 나가는지와 컨트롤러가 어떻게 닫는지(HOLD 사유)를 본다. 알고 두는 한계: 이전이 10분 넘게 진행 중이어도 다시 나가므로 컨트롤러가 그 사건을 HOLD로 닫아 #alerts-gpu `RecoveryHold`가 한 번 더 울릴 수 있다(진행 중인 이전은 그대로 — K8s `afc6e34` 코드로 본 것, 실제 실행 전) · 세대를 올린 뒤 멈춘 복구는 다시 내도 `straggler_migration_limit` HOLD만 더 난다(재알림 구실) · 다시 낸 사건의 감지 시간은 0초 근처로 찍힌다
- [x] (나) 학습 코드 오류 판정을 실제 제출로 확인(GPU-356, 2026-12-04 구현 · 같은 날 v1.65.0 반영 뒤 eks-a에서 2건): 일부러 틀린 `train.py` 2종을 냈다. 없는 모듈 `import`(작업 `a70b3860`, 예외 종류로) = 예외 줄 14:15:08 → `refuse` 14:15:49 → 컨트롤러 `REJECTED` · `NEEDS_CONFIG_FIX`. step 전에 `raise RuntimeError`(작업 `27a62caf`, 첫 세대 진행 없음으로) = 예외 줄 14:17:45 → `refuse` 14:18:49. 둘 다 새 세대가 뜨지 않았고 #alerts-gpu `RecoveryRejected`(`classifier_refuse`)가 한 번씩 왔다. **같이 본 것**: 첫 건에서는 `refuse`보다 10초 먼저 Pod 종료 신호가 작업을 못 찾은 채(`job_id` null) `hold`로 따로 나가 `RecoveryHold`(「전역 복구 감시 · 장애 분류기가 추가 확인을 요청함」)가 한 줄 더 왔다. Pod가 뜨자마자 죽으면 지표에서 그 Pod의 작업을 못 찾을 수 있다(기존 동작, 둘째 건에서는 안 나감) → 작업을 못 찾은 Pod 종료는 뒤따르는 작업 실패 신호를 기다리게 할지는 후보로 둔다. 남은 일: 사용자 화면에 이 줄을 보여 주는 방법(Backend · Frontend 노찬경) · 특정 step에서만 터지는 버그(재시작 뒤 같은 step에서 또 죽으면 알 수 있다)
- [ ] (나 · 한송이) `pod_exit` 대기 30초를 E2E 실측으로 조정
- [ ] (나) 알람이 한꺼번에 몰릴 때(GPU-344): 알람 하나를 잠금 하나 안에서(조회 → 판정 → 발행) 처리하므로 한 번에 한 건이다. kind 시험(12/02, `scripts/classifier-burst-kind.sh`)에서 동시 30건까지 누락 · 중복은 없었고, 지연은 건수 × 한 건 처리 시간(조회 약 3번)이었다. 운영 실사건의 한 건 처리는 0.02 ~ 0.07초라 평소에는 15건 동시여도 약 1초지만, Mimir 조회가 1초 느려지면 15건의 마지막 사건이 약 80초에 나간다. **고칠지(조회를 잠금 밖으로)는 EKS가 켜진 상태에서 조회 부하(k6)를 걸고 분류기의 조회 시간을 실측한 뒤 정한다.** 값은 `docs/measurements/2026-12-02-classifier-burst.md`
- [x] (나 · 한송이) 학습 멈춤(`stall`, 3.4절, GPU-284) 켜기 전 EKS 확인 — 2026-12-10: ① 꺼진 채 통신 버리기에서 `FailoverTrainingStalled` + 128초 firing · 사건 없음 ② 켠 뒤(Gitops #179, 운영에서 켜짐) + 113초에 사건 → 컨트롤러 `RETRY_GROUP`(`training_stalled`) → 세대 2 첫 진행 + 278초 · `RECOVERED`. 값은 `docs/measurements/2026-12-10-vpn-cut-s3-403-stall.md` 4절. 남은 것 = step이 긴 학습의 오탐
- [ ] (김현수) `job.lifecycle` 토픽 보존 기간, rank별 종료 사유 `job.trainer_exited` 도입 여부
- [x] (나) 종료 코드 75 무시 삭제(11/25, GPU-223): trainer(GPU-244) · Backend jobspec에서 75가 없어져 판정 표 `ignore.exit_code`를 `[0]`으로, 3.1절 · fault-event.md 「이벤트를 만들지 않는 종료」도 고침

## 9. HOLD 증거 재조회 (2026-12-07, GPU-365)

알람이 아니라 **요청**으로 움직이는 유일한 길이다. 운영자가 Admin 화면에서 HOLD 사건의 「증거 재조회」를 누르면 Backend가 요청 토픽에 봉투 1건을 내고(Backend #59), 분류기가 그 작업 · 세대의 실패를 다시 조사한다. 계약은 한송이와 2026-12-07에 맞췄다.

**받는 것.** type `recovery.evidence_recheck_requested`이면서 `payload.action`이 `recheck_fault`인 것(이 절)과 `recheck_vpn`(9.1절). 배치 · init 재확인(`recheck_placement` · `recheck_init`)은 다른 서비스 몫이라 건드리지 않는다. Backend가 이 조치를 내는 HOLD 사유는 둘이다.

| HOLD 사유 | 뜻 |
|---|---|
| `unclassified_job_failure` | `job.failed`가 왔는데 컨트롤러가 300초를 기다려도 맞는 분류기 사건이 없었다 |
| `old_placement_mismatch` | 분류기 사건의 세대 · 클러스터 · 노드가 컨트롤러의 배치 기록(그 세대의 `active_nodes`)과 안 맞는다 |

쓰는 값: 봉투의 `cluster` · `job_id` · `generation`(= 확인할 원래 세대), payload의 `request_id` · `source_event_id` · `expires_at`(Unix 초). `source_event_id`는 `job.failed`의 ID일 수도 있어 **조회 키로 쓰지 않는다.** payload의 `node`도 쓰지 않는다 — 그 값이 틀려서 온 요청일 수 있다.

**거르기** (`recheck.py` `Inbox`). 조사 전에 순서대로 본다.

| 경우 | 처리 | 결과 토픽 |
|---|---|---|
| 다른 type · 다른 action | 버림 | 안 냄 |
| 값이 없거나 모양이 틀림(작업 ID · 클러스터 등은 조회식에 들어가므로 좁게 받는다) | 버림 | 안 냄 |
| `expires_at`이 지남 | 버림. Backend가 이미 만료로 본다 | 안 냄 |
| 같은 `(source_event_id, request_id)`를 이미 받음 | 버림 | 안 냄 |
| 그 세대가 끝났다(세대가 올랐거나 `job.cancelled` · `job.fenced`) | 조사하지 않음 | `execution_inactive` |

`job.lifecycle`을 못 읽고 있으면 마지막 줄을 못 거르고 조사한다. 새 사건이 나가도 복구 여부는 컨트롤러가 다시 확인한다.

**조사** (`enrich.py` `failed_execution` → `pipeline.py` `republish`). 두 HOLD 사유 모두 같은 방법이다.

1. 그 작업 · 세대의 Pod가 그 클러스터에 있었나(KSM `kube_pod_labels`, 최근 24시간). 없으면 근거 없음
2. 실패 시각을 찾는다: trainer가 `Completed`가 아닌 사유로 끝난 시각(룰 `FailoverPodExit`과 같은 근거)과 관리 클러스터 JobSet이 Failed가 된 시각(룰 `FailoverJobFailed`와 같은 근거) 가운데 이른 쪽. 둘 다 없으면 근거 없음
3. 작업 실패 알람이 왔을 때와 같은 원인 조회(3.3절: 실패 줄의 노드 · 메모리 부족 · 코드 오류 · 쫓겨남 · 재조정)를 **지금이 아니라 실패 시각 기준으로** 돌린다
4. 같은 판정 표로 판정해 새 `event_id`로 `gpu.fault`를 낸다. 사건에 `recheck_request_id` · `source_event_id`가 실린다(fault-event.md 2절)

- 노드는 그 실행의 로그 · Pod에서 나온 것만 싣는다. 「세대 1이 node-a에 있었다」는 것만으로 노드를 바꾸지 않는다
- 중복 제거를 건너뛴다. `dedup_key`는 같은 실패의 먼저 낸 사건과 같다(fault-event.md 2.1절)
- 그때 수집 경로가 죽어 있었으면(`collector_healthy: false`) 판정이 `hold`가 된다. 이 사건은 내지 않는다: 확인하지 못했다는 사건을 또 보내도 HOLD는 그대로다
- 24시간보다 오래된 실패는 찾지 않는다. 그보다 오래되면 그 작업이 중단 · 펜싱됐는지도 모른다(`job.lifecycle` 기억이 24시간, 7절)
- **종료형 장애만 다시 찾는다.** 원본이 Xid 같은 하드웨어 사건이었어도 재조회로 나가는 것은 작업 실패 사건(`source: pod`)이다

**결과.** 조사했거나 끝난 세대였으면, 새 사건을 냈든 안 냈든 결과 토픽에 type `recovery.evidence_recheck_result` 1건을 낸다. 봉투는 요청과 같은 형식(`source: classifier`, 파티션 키 `job_id`)이고 `event_id`는 `hold-recheck-result/<source_event_id>/<request_id>`로 요청마다 고정이다.

| `payload.result_code` | 뜻 | `payload.new_event_id` |
|---|---|---|
| `published` | 그 실행의 실패를 확인했고 새 `gpu.fault`를 냈다 | 그 사건의 `event_id` |
| `no_evidence` | 조회는 됐는데 그 실행의 Pod나 실패 흔적이 없다 | 없음 |
| `lookup_failed` | 판단하지 못했다: Mimir 조회 실패 · 그때 수집 경로가 죽어 있었음 · `gpu.fault` 발행 실패 | 없음 |
| `execution_inactive` | 그 세대는 끝났다(세대가 올랐거나 사용자 중단 · 펜싱) | 없음 |

payload 공통 필드: `request_id` · `source_event_id` · `action`(`recheck_fault`) · `result_code`. 결과를 못 보내면 로그 `recheck.result_failed`만 남긴다(새 사건은 이미 나갔을 수 있어 다시 처리하지 않는다). Admin에는 그 요청이 만료로 보인다.

**켜기와 재시작** (`app.py`). 환경 변수 `RECHECK_REQUEST_TOPIC` · `RECHECK_RESULT_TOPIC`이 둘 다 있어야 켜진다. 둘 다 없으면 꺼져 있고(기본), 하나만 있거나 `KAFKA_BOOTSTRAP` · `MIMIR_URL`이 없으면 시작하지 않는다. 토픽 이름은 Backend의 `HOLD_EVIDENCE_REQUEST_TOPIC`과 맞춘다. 배포 매니페스트에는 아직 넣지 않았다.

- 요청은 대장만 읽는다. 대장이 되어 기억 복원(7절)이 끝나면 **따로 스레드에서** 요청 토픽을 읽기 시작한다. 알람 처리를 기다리게 하지 않는다: 밀린 요청은 조사에 시간이 걸리고, 토픽이 아직 없을 수도 있다
- 읽기 시작에 실패하면(토픽 없음 · 브로커 접속 불가) 로그 `recheck.reader_failed`만 남기고 재조회 없이 돈다. 알람 처리에는 영향이 없다. 다시 읽으려면 Pod를 다시 띄운다
- 시작할 때 요청 토픽의 최근 15분(요청 유효 시간)을 되읽는다. 대장이 바뀌는 사이에 온 요청을 놓치지 않으려는 것이다. 그 사이 이미 사건을 낸 요청은 `gpu.fault` 복원 때 사건의 `recheck_request_id`로 알아보고 다시 받지 않는다. 사건 없이 끝난 요청(근거 없음 등)은 한 번 더 조사하지만 사건은 나가지 않고, 결과만 같은 `event_id`로 한 번 더 나간다
- 지표 `classifier_recheck_requests_total{outcome}`: `published` · `no_evidence` · `lookup_failed` · `execution_inactive` · `expired` · `duplicate` · `not_ours` · `invalid` · `result_failed`(결과를 못 보냄). 로그 `recheck`(요청마다) · `recheck.enabled` · `recheck.reader`

### 9.1 VPN 상태 재확인 (`recheck_vpn`, 2026-12-10, GPU-220)

VPN 단절로 HOLD된 원본의 자동 정상화(10절)가 빠졌을 때 운영자가 관리자 화면에서 누르는 보조 수단이다(한송이 12/10 요청, 형식은 우리가 정해 보냄). 자동 정상화는 그대로 두고, 버튼은 「복구 승인」이 아니라 재조회 요청이다. 재시작 · 1시간 넘은 단절로 분류기가 원본을 잊은 경우에도 쓸 수 있게 요청이 원본 정보를 담아 온다.

**요청.** 위와 같은 토픽 · type, `payload.action: recheck_vpn`. 봉투의 `cluster` · `job_id` · `generation` = 원본 VPN 사건의 값(옛 세대), `payload.source_event_id` = 원본 `network` · `hold` 사건의 `event_id`(32자리 16진수가 아니면 `invalid`), `request_id` · `expires_at`은 위와 같다.

**거르기.** 중복 · 만료는 위와 같다. 다른 점: `job.fenced`로는 막지 않는다(컨트롤러가 VPN 단절 때 세대를 올려 멈춘 실행의 재개 신호라서). `job.cancelled`가 왔거나 더 새 세대가 `job.lifecycle`에 보이면 `execution_inactive`.

**조사** (`enrich.py` `site_now` · `rules.py` `site_back`). 지금 그 클러스터를 다시 본다. 정상 = 셋 다:

1. 그 클러스터 Agent 지표가 최근 1분에 표본 3개 이상(정상화 알람 `FailoverSiteRecovered`와 같은 기준)
2. AWS 근거가 60초 안의 것(`site_cause.max_evidence_age_seconds`)
3. 터널 1개 이상 UP · 정상 인스턴스(running − impaired) 1개 이상

| 상황 | 결과 |
|---|---|
| 셋 다 만족 | 정상화 사건을 내고 `published` |
| 근거는 읽었는데 지표가 안 들어오거나 터널 · 인스턴스가 아직 이상 | `still_down` |
| 지표 조회 실패 · 근거가 없거나 낡음 · `SITE_EVIDENCE` 꺼짐 · 사건을 못 냄 | `lookup_failed`(판단 못 함을 정상으로 치지 않는다) |

**내는 사건** (`pipeline.py` `recover_site`). 10절의 정상화와 같은 모양(`site` · `site` · `none` · `collector_healthy: true`, `site_evidence.state: recovered`)에 `job_id` · `generation`은 요청 값, `recovers_event_id` = 요청의 `source_event_id`, `job_running` = 그 작업 · 세대의 학습 Pod가 지금 Running인가, `recheck_request_id` · `source_event_id`도 싣는다. 원본을 기억하지 않아도 내고, 자동 정상화가 이미 나갔어도 새 `event_id`로 낸다. **분류기는 원본이 실제 VPN HOLD였는지 확인하지 않는다** — 받는 쪽(컨트롤러)이 `recovers_event_id`로 검증한다.

결과는 위 결과 토픽에 `payload.action: recheck_vpn`으로 나간다. `still_down` · `lookup_failed` 뒤에는 새 `request_id`로 다시 누르면 된다. 지표 `classifier_recheck_requests_total{outcome}`에 `still_down`이 더해진다.

## 10. 사이트 신호의 원인 구분과 정상화 (2026-12-08, GPU-220)

**상태: 운영에서 켜져 있다(2026-12-09 14:38, Gitops `monitoring/onprem/classifier`).** 한송이 요청(12/08)으로 만들었고, 사건 계약(`docs/fault-event.md` 2.2절)은 한송이(12/09) · 김현수(12/08)가 확인했다. 실제 사이트 장애 · VPN 단절로는 아직 돌려 보지 못했다(아래 「확인 필요」). 코드 기본값은 꺼짐이고, 꺼져 있으면 사이트 사건은 3.3절 표 그대로다.

**왜.** `FailoverSiteDown`은 「그 EKS의 Agent 지표가 2분 끊김」 하나만 본다. VPN이 끊겨도 EKS가 죽어도 같은 신호라, 지금까지는 둘 다 `site` · `fence_evacuate`로 내고 컨트롤러가 하트비트로 대신 갈랐다. 하트비트는 사이드카 생존 근거일 뿐이라 그것만으로는 어느 쪽인지 확정할 수 없고, 연결이 돌아와도 HOLD를 닫을 근거가 없다.

**근거를 모으는 길.** 모니터링 클러스터의 `site-evidence-exporter`(`deploy/monitoring-cluster/storage/site-evidence-exporter/`)가 15초마다 AWS EC2 API를 읽는다. 인터넷 경로라 VPN 터널을 타지 않는다.

| 지표 | 뜻 |
|---|---|
| `site_evidence_vpn_tunnels_up` · `_total` | AWS가 본 터널 중 UP인 수 · 전체 |
| `site_evidence_instances_running{eks_cluster}` | 그 EKS 이름표가 붙은 인스턴스 중 running인 수 |
| `site_evidence_instances_impaired{eks_cluster}` | 그중 EC2 상태 검사가 impaired인 수 |
| `site_evidence_last_success_timestamp_seconds{api}` | 조회에 마지막으로 성공한 시각(`vpn` · `instances`) |

분류기는 「웹훅만 받는다」의 예외인 조회(enrich)로 이 값을 읽는다: 사이트 신호를 받을 때 Mimir에서 지금 값을 읽고(`enrich.py` `_site_readings`), 원인은 `rules.py` `site_evidence()`가 `rules.yaml` `site_cause` 절의 기준으로 정한다.

| AWS가 본 터널 | 정상 인스턴스(running − impaired) | `cause` | category · action · confidence |
|---|---|---|---|
| 전부 DOWN | 1대 이상 | `management_path` | `network` · `hold` · 0.8 |
| 1개 이상 UP | 0대 | `eks` | `site` · `fence_evacuate` · 0.9 |
| 그 밖 | | `undetermined` | `site` · `hold` · 0.5 — 원인을 모르면 자동 대피를 시작하지 않는다(한송이 2026-12-09) |
| 값이 하나라도 없거나, 조회 성공 시각이 60초 넘게 낡음 | | `undetermined` | 위와 같음 |

- 작업마다 1건, `job.lifecycle` 거르기, 못 읽으면 `hold`는 3.3절과 같다. 사건에 `site_evidence`(원인과 그때의 값)가 실린다.
- **알람이 울리는 동안 재전송(1분)마다 근거를 다시 읽는다.** 조치가 달라지면 중복 제거의 재판정 규칙대로 같은 `dedup_key` · 새 `event_id`로 나간다: `hold`(VPN 단절 · 원인 미확정) 뒤 EKS 장애로 확인되면 `fence_evacuate`. 반대 방향은 안 나간다 — `hold`는 먼저 낸 조치를 뒤집지 않는다(기존 규칙). 원인 미확정도 `hold`라서, 근거가 낡았다는 이유로 먼저 낸 판정이 뒤집히지 않는다.
- 온프레 인터넷이 끊긴 경우는 알람 룰이 억제해 사건이 없다(지금과 같음). AWS 조회도 같은 회선을 쓰므로 그때는 근거도 못 읽는다.

**정상화.** 룰 두 개(`failover.yml`): 기록 룰 `failover:site_unreachable`이 「지금 2분째 안 보이는 EKS」를 그때그때 남기고(회선이 돌아오면 Agent가 밀린 샘플을 채워 넣어, 나중에 `up`을 조회하면 빈칸이 없다), `FailoverSiteRecovered`(`signal: site_recovered`)가 「최근 10분 안에 끊겼고 지금 1분에 샘플 3개 이상」일 때 울린다. 분류기는 그 클러스터로 낸 사이트 사건(`site_evidence`를 실은 것)마다 정상화 사건 1건을 낸다: `site` · `none`, `site_evidence.state: recovered` · `recovers_event_id` · `job_running`. `dedup_key`의 코드는 `site_recovered`다(2026-12-11): 끊김 사건과 같은 `site`를 쓰면, 정상화 뒤 45초 안에 다시 끊긴 사건(`hold`)이 ±45초 창의 중복으로 걸러져 사건도 안 나가고 기억에도 안 남는다(12/11 터널 재끊김에서 실제로 일어남).

- 새 세대로 옮겨졌거나 의도된 종료(`job.fenced` · `job.cancelled`)가 온 작업은 내지 않고 잊는다. **단, VPN 단절(`management_path`)로 낸 `hold`는 펜싱(`job.fenced`)으로 멈춘 것만으로는 빼지 않는다**(2026-12-10, 한송이 요청): 컨트롤러가 VPN 단절 때 세대를 올려 학습을 멈추고 정상화를 받아 다시 시작할 수 있어(K8s `recovery-controller/docs/vpn-hold.md`), 멈췄다고 빼면 재개 신호가 사라진다. 이때 `job_running`은 false다. 사용자가 중단했거나(`job.cancelled`) 더 새 세대가 실제로 제출된 작업은 VPN 단절이어도 내지 않는다 — 여기서 세대는 `job.lifecycle`에서 본 것이라, 컨트롤러가 펜싱 표의 세대만 올린 상태는 「새 세대」가 아니다.
- **VPN 단절로 낸 `hold`의 정상화는 AWS가 터널 UP을 보일 때까지 기다린다**(2026-12-11): 컨트롤러는 `vpn_tunnels_up > 0`을 실은 정상화만 받는데(K8s `vpn_hold.py`), AWS의 터널 상태 반영이 지표보다 약 80초 늦다(12/11 실측: 지표 복귀 14:01:50 · AWS 터널 UP 14:03:14). 지표가 돌아온 즉시 내면 터널 0이 실려 `vpn_recovery_evidence_invalid`로 버려지고 HOLD가 남는다. 그래서 9.1절 버튼과 같은 기준(`rules.py` `site_back`: 터널 1개 이상 UP · 정상 인스턴스 1개 이상 · 근거 60초 안)을 만족할 때만 내고, 아니면 로그 `site_recovered.waiting_tunnel`을 남기고 다음 재전송 때 다시 본다. EKS 장애 · 원인 미확정 사건의 정상화는 기다리지 않는다.
- 알람은 10분 울리지만 원본마다 한 번만 낸다(낸 것은 기억에서 지운다). 발행에 실패한 것 · 터널을 기다리는 것은 남아 다음 재전송 때 다시 낸다.
- **아직 정상화하지 않은 VPN 단절이 있는 작업 · 세대에는 VPN 단절을 다시 내지 않는다**(2026-12-11, 로그 `site.still_down`): 회선이 붙으며 Agent가 밀린 표본을 채우는 동안 `FailoverSiteDown`이 계속 울리고 `event_ts`(마지막 표본 시각)만 밀려(12/11 14:48:20 → 14:57:05) 새 키가 된다. 또 내면 기억이 둘째 사건으로 바뀌어 정상화가 그것만 닫고 첫 HOLD가 남았다. VPN 단절은 늘 `hold`라 막아도 잃는 판정이 없다. 다른 원인은 막지 않는다 — EKS 장애도 처음엔 `job.lifecycle`을 못 읽어 `hold`로 냈다가 대피로 바뀌어야 할 수 있고, 원인이 바뀌면(VPN 단절 → EKS 장애) 그대로 대피를 낸다.
- 낸 사이트 사건의 기억은 재시작 때 `gpu.fault`에서 되살린다(7절, 최근 1시간). **1시간 넘게 끊긴 사이에 대장이 바뀌면 그 사건의 정상화는 나가지 않는다.**
- 일부러 끈 EKS를 다시 켠 경우처럼 낸 사건이 없으면 버린다(`outcome="no_jobs"`).

**켜고 끄는 법.** 둘을 같이 켜고 같이 끈다(Gitops `monitoring/onprem/classifier`). 하나만 켜면: `SITE_EVIDENCE`만 = 원인은 나가고 정상화는 안 나감, `site_recovered`만 = 아무것도 안 나감.

- env `SITE_EVIDENCE=true` — 사이트 신호에 근거를 읽어 원인을 나눠 낸다
- `ENABLED_SIGNALS`에 `site_recovered` — Alertmanager 라우트에는 이미 있다(`values/alertmanager.yaml`)

켜져 있는 동안 exporter 지표가 Mimir에 있어야 한다(없으면 전부 `undetermined` = `hold`라 사이트 자동 대피가 멈춘다). 켜진 것은 분류기 시작 로그 `startup`의 `site_evidence: true`와 `signals`의 `site_recovered`로 확인한다(`deploy/README.md` 「분류기」).

**한계.**

- AWS가 터널 DOWN을 반영하는 지연을 모른다. 감지(약 135초)보다 늦어도 조치는 같다: 첫 사건이 `undetermined` · `hold`로 나가고, 뒤에 VPN 단절로 확인돼도 같은 `hold`라 다시 나가지 않는다(사건의 `cause`는 `undetermined`로 남는다). 반대로 EKS 장애에서 AWS 반영이 늦으면 대피가 그만큼(재전송 1분 단위) 늦어진다. 실제 주입(`deploy/README.md` ⑬)으로 지연을 잰다.
- 인스턴스가 살아 있다는 것은 학습이 돈다는 근거가 아니다. `management_path`는 「대피하지 말 것」까지만 말한다.
- 알람이 꺼진 뒤(끊긴 지 약 10분, 또는 펜싱)의 변화는 사건으로 나가지 않는다.
- exporter는 1개다. 죽으면 근거가 낡아 전부 `undetermined` · `hold`로 나가 **진짜 EKS 장애도 자동 대피가 시작되지 않는다.** 사람용 알람 `SiteEvidenceStale`(조회가 60초 넘게 실패한 상태 2분 · 지표 없음, `rules/classifier.yml`)이 알린다. 전체 장애 시험 전에 이 알람이 꺼져 있는지 본다.

**확인 필요**

- [x] (한송이) 계약 확인 — 2026-12-09: `undetermined`는 `hold` · 정상화는 `none` 사건으로 받되 기록만(`IGNORED`, HOLD를 풀지 않는다) · 칸 이름 그대로 (`docs/fault-event.md` 5절)
- [x] (김현수) 수집기가 `site_evidence`를 저장하는지 · 정상화 사건이 장애 집계에 새 건으로 안 잡히는지 — 2026-12-08: 수집기는 거부 없이 저장, 정상화 사건은 Data 022로 장애 집계에서 뺐다(운영 DB 적용). 켠 뒤 첫 사건에서 뷰를 다시 본다
- [x] (박기현) IaC 역할 `devoops-prod-onprem-site-evidence` apply · 인증서 발급 → exporter 등록(`storage/kustomization.yaml` · Agent scrape 잡) — 2026-12-08: v1.74.0에서 exporter가 떠서 지표 4종이 Mimir에 들어온다
- [ ] (나) 실제 확인 2건: 인스턴스 종료 방식 사이트 장애 → `eks` / VPN 단절 → `management_path` · `hold` → 복구 뒤 정상화. 터널 DOWN 반영 지연 측정
