# 장애 이벤트 JSON v1 (경계 문서 2)

분류기(온프레 모니터링 클러스터 172.30.0.31~.33, ADR-18)가 Kafka `gpu.fault` 토픽(172.30.0.40/.41/.42:9092, 파티션 키 = `node`)에 발행하는 "사고 보고서 한 장" (ADR-7 · ADR-8, 2026-11-05 반영. 이전 "HTTP POST" 표기는 폐기).
소비자는 둘: 복구 컨트롤러(매니저 k8s, 조치)와 수집기(김현수, DB 적재). 컨트롤러는 PromQL · LogQL · Xid 번호를 몰라도 이 문서만 보고 움직일 수 있어야 한다.
전달 보장은 최소 한 번. Kafka 재전송 중복은 소비 측이 `event_id`로 거른다(수집기 · 컨트롤러 모두). 같은 사건이 여러 경로로 올 때 한 번만 내는 것은 분류기 몫이다(`dedup_key`, 2.1절). HTTP POST는 kind · 단위 테스트의 컨트롤러 스텁에만 쓴다.

- 스키마: [`schemas/fault-event.v1.json`](../schemas/fault-event.v1.json) (JSON Schema 2020-12)
- 예시: [`schemas/examples/`](../schemas/examples/) (장애 유형별 8개, 전부 스키마 통과)
- 생산자: 분류기 (이태림) · 소비자: 복구 컨트롤러 (한송이), 수집기 → 데이터 DB (김현수)
- 사건 type 이름(수집기 분류용): `fault.detected`. 보류는 `fault.held`, 재판정은 `fault.reclassified` (김현수 DB 스키마와 합의 중)
- 변경: `schemas/` · 이 문서 변경 PR은 CODEOWNERS로 한송이 · 김현수가 리뷰어로 자동 지정되고, **둘 중 1명 승인 필수**. 형식 변경은 Slack에서 두 사람과 먼저 합의한 뒤 PR을 올린다

## 1. 역할 나눔

| | 분류기 (이벤트 JSON) | 복구 컨트롤러 |
|---|---|---|
| 아는 것 | 무슨 일이 났나, 원인이 뭔가 | 예비 GPU가 있나, 다른 클러스터가 살아 있나, 이미 복구 중인가 |
| 말하는 것 | `category` + `suggested_action` (**추천**) | 실제로 할 동작 (**결정**, `decide` span) |

분류기 룰이 바뀌어도(Xid 룰 수정, LLM 분류 추가) `suggested_action` 8개 값만 지키면 컨트롤러 코드는 그대로다.

## 2. 필드

「(선택)」이라고 적은 필드 말고는 모두 필수다. 해당 없는 값은 빼지 않고 `null`로 보낸다 (DB 컬럼이 항상 같도록).

| 필드 | 타입 | 뜻 |
|---|---|---|
| `schema_version` | `"1"` | 고정 |
| `event_id` | 32자 hex | 이벤트 ID. **`traceparent`의 trace-id와 같은 값** (스키마로는 못 막아서 분류기 테스트로 검증). 전부 0은 거부 |
| `traceparent` | W3C | trace-id · parent-id가 전부 0이면 W3C 무효 값이라 거부. 컨트롤러는 이걸 부모로 `decide` span을 연다 → 분류기 · 컨트롤러 · 학습 Job span이 한 trace로 이어짐 |
| `ts` | UTC 시각 | **원본 신호 발생 시각** (커널 로그 시각 등). 분류기가 받은 시각 아님 → 감지 지연 = 분류기 span 시작 − `ts` |
| `cluster` · `az` | 문자열 | 예: `eks-a`, `us-east-2a` (클러스터 이름은 ADR-32의 `eks-a` · `b` · `c`) |
| `node` | 문자열 / null | site 이벤트는 null. **「학습 작업 실패」 사건**(관리 클러스터 JobSet이 실패로 끝남, 2026-11-25 GPU-220)은 trainer 로그에서 가장 먼저 죽은 Pod의 노드를 찾아 넣고, 못 찾으면 null이다(2026-11-26 GPU-288. 그 전에는 항상 null). 그래서 **`node`가 null인지로 이 사건을 구분하지 않는다** — 구분은 `dedup_key` 대상이 `cluster/job_id/g<세대>` 모양인지로 한다(2.1절). `job_id` · `generation`은 채워진다. 전 랭크가 같이 죽었으면 「먼저 죽은 노드」일 뿐이니 격리 근거로 쓰지 않는다(action은 `restart_in_place`). **「학습 멈춤」 사건**(step이 90초째 안 오름, 2026-12-08 GPU-284)도 `source: pod`이고 `node`는 항상 null이다 |
| `gpu_uuid` | `GPU-…` / null | dcgm-exporter 레이블(pci_bus_id → UUID)로 채움 |
| `job_id` | 문자열 / null | **학습 작업 ID** = 백엔드가 만드는 8자리 hex (예 `3f9a1c2e`). k8s JobSet 이름 `job-3f9a1c2e-g0003`이 아니다. 분류기는 **Mimir의 kube-state-metrics 지표**로 찾는다: `kube_pod_info{node}` → `kube_pod_labels{label_devoops_job_id, label_devoops_generation}` (각 클러스터 KSM이 remote_write로 보낸 것, KSM `--metric-labels-allowlist` 필요). EKS API를 직접 부르지 않으므로 VPN·EKS 권한이 없어도 되고, VPN이 끊겨도 마지막 매핑이 남는다 (2026-11-11 김현수 지적으로 정정). 못 찾으면 null. **site는 클러스터가 끊기기 직전에 Running이던 작업마다 이벤트 1건**(작업이 없으면 이벤트 없음, 조회 실패 · 그 시각 KSM이 안 긁히고 있었으면 null로 1건. 2026-11-24 GPU-220) |
| `generation` | 정수 / null | 세대 번호. 원본은 DynamoDB 펜싱 테이블 `devoops-job-fencing` (ADR-6). Pod 라벨 `devoops/generation`에서 읽음 |
| `source` | enum | `dcgm` · `dmesg`(커널 로그, journald 경유) · `pod`(Pod 종료 · 학습 작업 실패 · **학습 멈춤** — 멈춤은 작업이 아직 살아 있다. `dedup_key`의 코드가 `stall`, `raw.metric`이 `train_current_step`, `docs/classifier.md` 3.4절) · `straggler` · `site` · `spot` · `node`(GPU 노드가 사라짐: NotReady · Node 삭제. 클러스터 지표는 계속 오는 경우만, 끊기면 `site`) |
| `raw` | 객체 | 분류 근거 원본. `xid` · `exit_code` · `metric` · `value` · `log_line` (해당 없으면 null) |
| `correlated` | 배열 | 상관 창 안에서 함께 본 다른 알람 (`alert` · `source` · `ts`) |
| `collector_healthy` | bool | 분류 시점에 그 노드의 수집 경로(Prometheus Agent · Fluent Bit · OTel 게이트웨이)가 살아 있었나 |
| `dedup_key` | 문자열 | 같은 사건 식별 키. `대상\|코드\|기준 시각(epoch 초)`. 규칙은 2.1절 |
| `category` | enum | `hw` · `hw_warn` · `driver` · `app` · `infra` · `site` · `network` · `straggler` |
| `confidence` | 0~1 | 분류 확신도. Xid 하나로 원인 확정 불가(NVIDIA 공식 입장)라서 둠 |
| `suggested_action` | enum | 아래 3절 8개 |
| `straggler_evidence` | 객체 (선택) | 스트래글러 판정 근거. `category: straggler`일 때만 넣는다. `duration_seconds`(느린 상태가 이어진 시간) · `cause_node`(원인 노드, **이벤트의 `node`와 같은 값** — 스키마로는 못 막아서 분류기 테스트로 검증) · `estimated_gain_seconds`(순절감 = 그대로 둘 때 손해 − 이전 비용 C, 음수 가능). 시간은 전부 **정수 초**. 필드 이름은 컨트롤러 FSDP-002와 같다 |
| `recheck_request_id` · `source_event_id` | 문자열 (선택, 둘이 항상 같이) | **HOLD 증거 재조회로 낸 사건에만 있다**(2026-12-07 GPU-365, 한송이 확인). 운영자가 Admin에서 HOLD 사건의 증거 재조회를 요청하면(`recovery.evidence_recheck_requested`, `action: recheck_fault`) 분류기가 그 작업 · 세대의 실패를 다시 조사해 새 사건을 낸다. `recheck_request_id` = 그 요청의 `request_id`, `source_event_id` = 요청이 가리킨 원본 사건의 ID(`gpu.fault`의 `event_id`일 수도, `job.failed`의 ID일 수도 있다). **추적용이다.** 다른 필드의 뜻과 컨트롤러의 판단은 알람으로 낸 사건과 같다. 알람으로 낸 사건에는 두 필드가 없다(null로도 보내지 않는다) — `docs/classifier.md` 9절 |
| `site_evidence` | 객체 (선택) | **사이트 사건의 원인 근거와 정상화 표시**(2026-12-08 GPU-220, 한송이 요청 — 12/09 계약 확정 · 운영 분류기에서 켜짐). `source: site`일 때만 넣는다. 뜻과 값은 2.2절 |

스키마가 강제하는 규칙 두 개:

- `collector_healthy: false`면 `suggested_action`은 `hold`만 허용 (site 제외: 사이트 장애면 수집 경로가 죽는 게 당연함)
- `category: site`면 `node` · `gpu_uuid`는 null
- `category: straggler` + `suggested_action: evacuate_preemptive`면 `straggler_evidence` 필수, `duration_seconds` ≥ 180 · `estimated_gain_seconds` ≥ 1 (ADR-37, 컨트롤러 조건과 같은 값. 2026-12-02에 600 → 180, GPU-296)
- `straggler_evidence`는 `category: straggler`에만 허용. `hold`에는 값 제한 없이 넣을 수 있다(HOLD 이유 확인용)
- `recheck_request_id`와 `source_event_id`는 둘 다 있거나 둘 다 없어야 한다
- `site_evidence`는 `source: site`에만 허용. `state: down`이면 `cause` 필수, `state: recovered`면 `recovers_event_id` 필수 · `suggested_action`은 `none`, `cause: management_path`면 `category: network` · `suggested_action: hold`. `management_path` · `eks`는 그 판정을 받치는 값이 있어야 한다(터널 · 인스턴스 값과 `aws_observed_at`이 null이 아니고, `management_path`는 `vpn_tunnels_up` 0 · `instances_running` ≥ 1, `eks`는 `vpn_tunnels_up` ≥ 1)
- `dedup_key`는 `대상|코드|10자리 epoch 초` 형식만 허용 (ISO 시각 문자열 금지: `…11Z`와 `…11.000Z`가 다른 키가 되는 것 방지)

### 2.1 중복 처리 규칙

같은 사건이 여러 번 올 수 있다. 경로가 둘(커널 로그 · DCGM)이고, Fluent Bit · 게이트웨이 재시작이나 Alertmanager 재전송도 있다.

**키 만들기 (분류기)**

- 대상 = `gpu_uuid` (spot · node는 `node`, site는 `cluster/job_id` — 작업마다 다른 사건이라서. `job_id`가 null이면 `cluster`. 학습 작업 실패 · 학습 멈춤은 `cluster/job_id/g<세대>`), 코드 = `raw.xid` (없으면 `source`. 학습 멈춤만 `stall` — `source`가 작업 실패와 같은 `pod`라 키가 겹치지 않게. 사이트 정상화(`site` · `none`)는 `site_recovered` — 끊김 사건과 키가 겹치면 45초 안에 다시 끊긴 사건이 중복으로 걸러진다(2026-12-11)). 예 `eks-a/3f9a1c2e|site|1795010531` · `eks-a/3f9a1c2e|site_recovered|1795010891` · `eks-a/3f9a1c2e/g3|pod|1795010531` · `eks-a/3f9a1c2e/g3|stall|1795010531`
- 같은 대상+코드 이벤트가 이미 본 사건의 기준 시각 **±45초** 안의 `ts`면 같은 사건 → 그 사건의 키를 그대로 쓴다
- 아니면 새 사건 → 이 이벤트의 `ts`(epoch 초)가 기준 시각
- 비교는 도착 시각이 아니라 `ts`(신호 발생 시각)로 한다. 로그 경로가 몇 시간 뒤 살아나 밀린 줄이 와도 같은 사건으로 묶인다

**창 45초 근거**: 같은 사건이 두 경로로 올 때 `ts` 차이의 최댓값 + 여유.

| 구간 | 최대 지연 |
|---|---|
| dcgm-exporter 수집 주기 (Xid 필드 230만 5초로 설정, 기본값 30초) | 5초 |
| Prometheus Agent 스크레이프 | 15초 |
| 룰 평가 주기 | 15초 |
| 합계 (커널 로그 경로는 원본 시각이라 0) | 35초 → 여유 10초 더해 **45초** |

위 주기를 바꾸면 창도 다시 계산한다. 5주차 Xid 주입 실험에서 두 경로의 실제 `ts` 차이를 재서 조정한다.
창을 너무 키우면 제자리 재시작 직후 같은 고장이 다시 났을 때 같은 사건으로 묶여 반복 횟수(`refuse` 승격)에서 빠진다.

**누가 무엇으로 거르나 (분류기 · 컨트롤러 · 수집기)**

- Kafka는 최소 한 번 전달이라 같은 메시지가 두 번 올 수 있다. 수집기는 `event_id`로 거른다(`ON CONFLICT (event_id) DO NOTHING`). `event_id`는 재전송에도 같다
- 컨트롤러도 **`event_id`로만** 중복을 판정한다. `dedup_key`는 중복 제거에 쓰지 않는다 (한송이 2026-11-17, K8s develop 코드 기준). 같은 `event_id`로 내용만 바꿔 보내면 ID 충돌로 거부된다
- 그래서 **같은 사건을 한 번만 내는 것은 분류기 책임이다.** 분류기는 직전에 보낸 이벤트와 **키와 `suggested_action`이 둘 다 같으면** 다시 보내지 않는다. 이걸 빠뜨리면 두 경로(커널 로그 · DCGM)의 같은 사건이 컨트롤러에 새 사건 두 건으로 들어간다
- **한 작업의 랭크들이 같이 죽은 경우**(2026-12-01 GPU-220): Pod 종료 사건의 대상은 Pod라 키가 랭크마다 다르지만, 같은 `job_id` · `generation`에 같은 `suggested_action`의 종료 사건(`source: pod`)을 이미 냈으면 둘째부터는 내지 않는다. 그 전에는 랭크 수만큼 나갔다(컨트롤러 거절 카운터도 작업당 2). action이 다르면(한 랭크만 메모리 부족 등) 각각 나간다
- 키는 같고 action이 바뀌었으면 **새 `event_id`로** 보낸다(재판정 `fault.reclassified`, `dedup_key`는 그대로). 컨트롤러는 새 사건으로 받고, 실제로 새 복구를 시작할지는 그때의 실행 세대와 펜싱 상태를 보고 정한다 (예: 08 `hold` → 01 `isolate_migrate`)
- 단, **이미 낸 조치를 `hold`로 낮추는 재판정은 내지 않는다.** `hold`는 「확인하지 못했다」는 뜻이라 먼저 낸 판정보다 아는 것이 많지 않다(2026-12-07 실제 스팟 회수: 예고 알람이 다시 왔을 때 노드가 이미 내려가는 중이라 수집 경로를 확인하지 못했고, 그 `hold`가 진행 중이던 이전을 멈췄다 — GPU-219)
- **HOLD 증거 재조회로 낸 사건은 이 규칙을 건너뛴다**(2026-12-07 GPU-365): 같은 실패로 이미 낸 사건이 있고 `suggested_action`이 같아도 **새 `event_id`로** 낸다. 운영자가 다시 조사하라고 한 것이기 때문이다. `dedup_key`는 같은 실패의 먼저 낸 사건과 같고(측정 뷰는 한 건으로 센다), 봉투 type은 `fault.detected`다. 같은 요청을 두 번 처리하지 않는 것은 분류기가 `(source_event_id, request_id)`로 한다. `hold`로는 내지 않는다

### 2.2 사이트 사건의 원인 구분과 정상화 (`site_evidence`, 2026-12-08 GPU-220)

**상태: 확정(한송이 2026-12-09 · 김현수 2026-12-08), 운영 분류기에서 켜짐(2026-12-09, `SITE_EVIDENCE` · `site_recovered`). 실제 사이트 장애 · VPN 단절로는 아직 확인 전이다. 꺼져 있으면 사이트 사건은 이 절이 없던 때와 같다.**

EKS 지표가 2분 끊기면 분류기는 VPN이 끊긴 것인지 EKS가 죽은 것인지 모른 채 `site` · `fence_evacuate`를 냈다. 이제 VPN을 안 타는 길(AWS EC2 API, 모니터링 클러스터의 `site-evidence-exporter`)로 본 터널 · 인스턴스 상태를 근거로 싣고 원인을 나눈다.

| AWS가 본 터널 | 정상 인스턴스(`instances_running` − `instances_impaired`) | `cause` | `category` · `suggested_action` |
|---|---|---|---|
| 전부 DOWN | 1대 이상 | `management_path` | `network` · `hold` |
| 1개 이상 UP | 0대 | `eks` | `site` · `fence_evacuate` |
| 그 밖(둘 다 이상하거나, 둘 다 정상인데 지표만 끊김) | | `undetermined` | `site` · `hold` |
| 근거가 60초 넘게 낡았거나 못 읽음 | | `undetermined` | `site` · `hold` |

- `site_evidence` 필드: `state`(`down`) · `cause` · `observed_at`(분류기가 근거를 읽은 시각) · `vpn_tunnels_up` · `vpn_tunnels_total` · `instances_running` · `instances_impaired` · `aws_observed_at`(AWS 조회에 마지막으로 성공한 시각). 못 읽은 값은 null. 마지막 지표 시각은 지금처럼 `ts`
- **판정은 알람이 울리는 동안만 한다**(끊긴 뒤 약 2분 ~ 10분, 펜싱되면 그때까지). 그동안 1분마다 근거를 다시 읽어, 조치가 달라지면 같은 `dedup_key`의 재판정 사건으로 낸다: `hold`(VPN 단절 · 원인 미확정)로 낸 뒤 EKS 장애로 확인되면 `fence_evacuate`가 나간다. 반대로 `fence_evacuate`를 낸 뒤의 `hold`는 내지 않는다(아는 것이 적은 판정이 먼저 낸 판정을 뒤집지 않는다). 알람이 꺼진 뒤의 변화는 사건으로 나가지 않는다
- **온프레 인터넷이 끊긴 경우는 지금처럼 사건을 내지 않는다**(알람 룰이 1.1.1.1 프로브 실패로 억제)
- AWS 조회도 pfSense · 회선은 VPN과 같이 쓴다. 조회가 안 되면 `undetermined`(`hold`)다. **원인을 모르면 자동 대피를 시작하지 않는다(한송이 2026-12-09)** → exporter가 죽어 있으면 진짜 EKS 장애도 `hold`로 나간다. 사람용 알람 `SiteEvidenceStale`이 그 상태를 알린다
- **인스턴스가 살아 있다는 것은 학습이 돈다는 근거가 아니다.** `management_path`는 「대피하지 말 것」까지만 말한다. 학습 생존(하트비트 · 진행)과 옛 실행 종료 증거는 컨트롤러가 계속 검증한다
- EKS API는 비공개 전용이라 「API에 닿는가」는 VPN 경로와 같은 신호다. 따로 근거로 싣지 않는다

**정상화 사건.** 끊겼던 클러스터의 Agent 지표가 1분 연속 다시 도착하면, 그 클러스터로 냈던 사이트 사건(`state: down`)마다 1건을 같은 토픽으로 낸다.

- `source: site` · `category: site` · `suggested_action: none` · `collector_healthy: true`, `job_id` · `generation`은 원본 사건과 같다
- `site_evidence`: `state: recovered` · `recovers_event_id`(원본 사건의 `event_id`) · `job_running`(그 작업 · 세대의 학습 Pod가 지금 Running인가, 못 읽으면 null) · 그때의 터널 · 인스턴스 값
- `ts` = 지표가 다시 도착한 시각. `dedup_key`의 시각도 이 값이라 원본 사건과 키가 다르다
- 원본 사건마다 한 번만 낸다. 이미 새 세대로 옮겨졌거나 의도된 종료(`job.fenced` · `job.cancelled`)가 온 작업에는 내지 않는다. **예외: 원본이 `cause: management_path`(VPN 단절 · `hold`)면 그 세대가 펜싱(`job.fenced`)으로 멈췄어도 낸다**(2026-12-10) — 원본과 같은 `job_id` · `generation` · `recovers_event_id`, `job_running: false`. 사용자가 중단했거나(`job.cancelled`) 더 새 세대가 `job.lifecycle`에 보이는 작업에는 이 경우에도 내지 않는다
- 정상화는 「수집 경로가 돌아왔다」는 사실만 말한다. 이 사건만으로 HOLD를 풀지, 다른 조건을 더 볼지는 컨트롤러가 정한다
- **VPN 상태 재확인으로 내는 정상화**(2026-12-10): 운영자가 관리자 화면에서 재확인을 누르면(요청 `payload.action: recheck_vpn`) 분류기가 지금 상태를 다시 보고, 돌아왔으면 같은 모양의 정상화를 1건 더 낸다. `job_id` · `generation` · `recovers_event_id`는 요청이 가리킨 원본 값이고 `recheck_request_id` · `source_event_id`가 붙는다. 분류기가 원본을 잊었어도 나가므로, 원본이 실제 VPN HOLD인지는 받는 쪽이 `recovers_event_id`로 확인한다. 요청 · 결과 형식은 `docs/classifier.md` 9.1절

## 3. suggested_action → 컨트롤러 동작

| suggested_action | 뜻 | 컨트롤러가 실제로 하는 일 |
|---|---|---|
| `restart_in_place` | GPU 멀쩡, 프로그램만 문제 (Xid 13 · 31 · 32 · 43 · 94 등, Pod 종료 · 학습 작업 실패 · 학습 멈춤 — 멈춤은 살아 있는 작업을 내리고 다시 띄운다) | 세대 +1 → 옛 JobSet 정리 · 중단 확인 → **원래 클러스터를 먼저 보는**(같은 노드는 보장 안 함. 빈 GPU가 잡 크기보다 적으면 디스패처가 다른 클러스터로 보낸다, ADR-38) 새 JobSet 재제출 → 승인 체크포인트에서 이어 감. Pod 재시작이 아니다: torchrun · Job · JobSet · Kueue 자동 재시작은 전부 꺼져 있고 재시작 주체는 컨트롤러뿐 (ADR-12) |
| `isolate_migrate` | 이 GPU 못 씀 (Xid 79 · GPU 노드가 사라짐) | 노드 cordon + taint `devoops/faulty` → 세대 +1 → 옛 JobSet 정리 · 중단 확인 → 같은 클러스터 예비 GPU(taint `devoops/spare`)로 새 JobSet (자리가 모자라면 디스패처가 다른 클러스터로, ADR-38). **GPU 노드가 사라진 경우(`source: node`)는 격리 없이 다시 시작한다**(노드가 이미 없다, 3.1절 예외) |
| `reset_then_migrate` | 이 GPU 리셋 필요 (Xid 48 · 64 · 95 · 119 · 120 · 140 등) | 먼저 다른 노드로 이전 → 빈 노드에서 GPU 리셋 → 성공하면 예비로 복귀, 실패하면 폐기 |
| `evacuate_preemptive` | 곧 죽거나 느려짐 (스팟 2분 통보, 스트래글러 — 스트래글러는 3.1절 조건을 통과할 때만, 아니면 HOLD) | 노드 격리 → 세대 +1 → 옛 실행 종료 확인 → 같은 클러스터 예비 GPU로 새 JobSet, **마지막 승인본에서 재개**. 스팟 회수 예고 때도 마지막 저장을 기다리지 않는다(ADR-36, 11/13. ADR-28의 120초 마지막 저장은 폐기) |
| `fence_evacuate` | 클러스터 전체가 사라짐 (AZ 장애) | 클러스터 펜싱(`devoops/fenced=true`) → 세대 +1 (옛 Job이 살아 있어도 승인 못 하게) → 옛 실행 중단을 확인할 수 없으므로 확인 어노테이션을 기다렸다가 다른 AZ 클러스터에서 재개 |
| `refuse` | 다시 띄워도 같은 자리에서 죽음. 분류기는 **메모리 부족**(컨테이너 `OOMKilled` · trainer 로그의 `CUDA out of memory` · 그 Pod의 커널 로그 `oom-kill` 줄)과 **학습 코드 오류**(trainer 로그의 파이썬 예외 줄이 코드 문제뿐인 종류이거나, 첫 세대가 한 step도 못 가고 예외로 죽음 — 2026-12-04 GPU-356, `docs/classifier.md` 3.3절)일 때 직접 낸다. 둘 다 `raw.log_line`에 그 줄이 실린다. 룰에 안 걸린 Pod 종료도 **분류 모델이 `app`으로 답하면** `refuse`로 낸다(2026-12-08 GPU-191, `docs/classifier.md` 5.4절, `raw.log_line` = 모델이 고른 줄). 같은 버그로 반복 사망은 컨트롤러가 횟수로 올린다 | 재시도 중단, 사용자에게 실패 알림 |
| `hold` | 애매함, 지켜봐야 함. 분류 모델이 Pod 종료의 원인을 플랫폼 문제(`category: infra`, 저장소 권한 등 — 다시 띄워도 안 풀림)로 답했을 때도 이 값이다(2026-12-08 GPU-191, `docs/classifier.md` 5.4절) | 아무것도 안 함. 반복되면 다음 이벤트에서 결정 |
| `none` | 기록만 (Xid 63, 92 등 전조 · 154 같은 보조 정보) | 아무것도 안 함, DB 저장만 |

세대 +1은 복구 종류와 상관없이 **Job을 다시 띄울 때마다** 복구 컨트롤러가 한 번 한다 (ADR-10). 위 표의 "세대 +1"은 그 공통 단계다.

**이벤트를 만들지 않는 종료**: 펜싱(사이드카가 세대 불일치 · 승인 거부로 `/ckpt/STOP`을 만들어 trainer가 스스로 멈춤) · 사용자 취소 · 정상 완료(exit 0)는 장애가 아니므로 `source=pod` 사건을 만들지 않는다. 펜싱 · 취소는 종료 코드가 아니라 Kafka `job.lifecycle`(`job.fenced` · `job.cancelled`)로 구분한다 (ADR-43). 예전에 펜싱을 뜻하던 종료 코드 75는 없어졌다(trainer GPU-244, 분류기 GPU-223).

### 3.1 세 문서의 액션 이름 대응 (매핑표, 2026-11-05 한송이 · 김성모 확인 · 2026-11-09 ADR-19 반영 · 2026-11-11 컨트롤러 contracts.md 기준 갱신 · 2026-11-17 ADR-38 · ADR-39 반영 · 2026-11-29 노드 고정 · 노드 소실 · 거절 알림 반영 · 2026-12-01 옛 노드 우선 · 스팟 · 스트래글러 자동 이전 · 복구 횟수 초기화 반영)

분류기(이 문서) · 복구 컨트롤러(한송이 "3. GPU·드라이버 장애복구" 4절) · 재배치 실행기(김성모 "평소 학습, 장애복구 시 스케줄링 방식" RelocationRequest)가 서로 다른 이름을 쓴다. 변환은 **컨트롤러가 한다**: Kafka에서 `suggested_action`을 읽어 자기 액션으로 결정하고, 실행이 필요하면 RelocationRequest를 만든다. 분류기는 이 표의 왼쪽 열만 낸다.

| `suggested_action` (분류기) | 컨트롤러 액션 (한송이) | RelocationRequest `action` (김성모) | 비고 |
|---|---|---|---|
| `restart_in_place` | `RETRY_GROUP` | `restartInPlace` | 세대 +1 · 새 JobSet은 공통, Recovery 큐로 4·5·7단계를 밟는다. **Pod만 죽은 경우(`source: pod`)는 옛 세대가 돌던 노드를 먼저 쓴다. 고정이 아니라 우선이다**(2026-12-01 갱신, GPU-312 — 11/29에는 「그 노드에만 뜬다」고 적었다): 컨트롤러가 RelocationRequest `spec.nodes`로 옛 노드를 주면 재제출본은 그 노드를 선호하고(preferred nodeAffinity), 다른 잡이 먼저 차지했으면 예비 노드 → 같은 클러스터 학습 노드 순으로 간다. 선호한 옛 노드는 RR `status.pinnedNodes`에 남는다(이름과 달리 「먼저 시도할 노드」다. K8s `scheduling/README.md`). 12/01 주입에서 Pod 종료 · Xid 13 사건의 새 세대는 옛 노드에서 재개됐다. `spec.nodes`가 없는 요청(노드 소실 — 아래 `isolate_migrate` 행)은 옛 노드 선호 없이 **원래 클러스터를 먼저 보며 예비 노드를 먼저 쓴다**. 이때 원래 클러스터 빈 GPU가 잡 크기보다 적으면 디스패처가 기다리지 않고 다른 클러스터로 보낸다(ADR-38, action 이름은 그대로). 어디에도 자리가 없어 15분을 넘기면 `AdmitDelayed`로 표시하고 계속 지켜보며, JobSet이 사라졌을 때만 Failed (김성모 11/11) |
| `isolate_migrate` | `QUARANTINE_AND_RETRY` | `moveToSpare` | 노드 cordon + `devoops/faulty` → 같은 클러스터 예비로. 예비가 없거나 고장 노드가 여럿이어도 이 action 그대로이고, 자리가 모자라면 디스패처가 다른 클러스터로 보낸다(ADR-38). GPU 노드 여러 대가 사라지면(`source: node`) 노드마다 1건이 나가고, 같은 작업의 둘째 건부터는 컨트롤러가 이미 복구 중이라 STALE로 닫는다(2026-11-24). **예외 — 노드 소실(`source: node`)**: 분류기는 그대로 `isolate_migrate`를 내지만 컨트롤러가 `RETRY_GROUP` → **노드 목록 없는 `restartInPlace`**로 바꾼다(2026-11-27 GPU-304 · GPU-306, K8s `recovery-controller/recovery/policy.py`). 노드가 이미 없어 격리할 것이 없으므로 격리하지 않고, 원래 클러스터 우선 · 예비 노드 우선으로 다시 시작한다. 사건에 `node`가 비어 있으면 HOLD(`node_identity_unresolved`). `QUARANTINE_AND_RETRY` → `moveToSpare`로 가는 것은 GPU · 드라이버 고장(`source: dcgm` · `dmesg` 등)과 스팟 회수 예고(`source: spot`)다. `moveToSpare`는 「고장 노드를 격리하고 다시 시작」이고 꼭 예비 노드로 가지는 않는다(예비를 먼저 쓰고 모자라면 학습 노드) |
| `reset_then_migrate` | `QUARANTINE_AND_RETRY` | `moveToSpare` | 컨트롤러 입장에선 `isolate_migrate`와 같다. GPU 리셋은 한송이 6절대로 **별도 운영 액션**(격리 뒤 수동 · 후속), 자동 리셋 안 함 |
| `evacuate_preemptive` | `QUARANTINE_AND_RETRY` | `moveToSpare` | 스팟 2분 통보 · 스트래글러. 세대를 먼저 올리고 **마지막 승인본에서 재개**한다 (ADR-19 v5, 컨트롤러 contracts.md). 사전 저장 뒤 옮기는 `PLANNED_MIGRATE`는 **보류**(컨트롤러에서 현재 HOLD). 스팟 회수 예고의 이 순서(승인본 확정 → 세대 +1 → 옛 실행 종료 → 재개)는 ADR-36(11/13)으로 확정됐다. ADR-28은 폐기. **스트래글러는 조건부**(ADR-37, 11/16): 분류기는 느린 상태가 600초 이상 이어지고 「그대로 둘 때 손해 ≥ 2 × 이전 비용 C」일 때만 이 값을 내고, 아니면 `category: straggler` + `hold`로 낸다. C(300초 — 2026-12-01 실측 1회 약 245초에 여유를 둠, 그 전 가정값 900초)와 안전 계수 2는 **분류기**가 계산해 `straggler_evidence.estimated_gain_seconds`에 순절감으로 넣고, 컨트롤러는 양수인지만 본다. 예비 용량 · 작업당 1회 · 수집 정상은 **컨트롤러**가 최종 확인한다. **같은 작업 · 세대 · 노드의 사건이 더 올 수 있다**(2026-12-03 GPU-296): 이 값을 낸 뒤 10분이 지나도 계속 느리면 분류기가 10분 간격으로 2번까지 새 `event_id` · 새 `dedup_key`(`ts` = 다시 낸 시각)로 다시 낸다(`docs/classifier.md` 3.3절). **정책 스위치는 없어졌다**(2026-12-01 GPU-334, 컨트롤러 2.19.0): 실행 모드면 항상 조건을 검사하고 옛 설정 `straggler_auto_migration_enabled: false`는 무시한다(관찰 모드는 실행 안 함). 용량은 디스패처에 묻는다 — 그 JobSet이 끝났다고 가정하고 예비 GPU가 1장 이상이며 작업 전체가 들어가면 통과, 조회 실패 · 용량 부족은 HOLD. 12/01 15:28의 스트래글러 사건은 스위치가 있던 때라 HOLD였고, 17:10의 사건은 실제로 옮겨졌다(느린 노드 격리 → 같은 클러스터의 예비 · 학습 노드에서 새 세대, 발행 → 재개 약 1분 55초, `docs/measurements/2026-12-01-fault-injection.md` 7절). **스팟 회수 예고(`source: spot`)** 는 `job_id` · `generation` · `node`가 모두 있어야 실행한다. 하나라도 비면 HOLD(`job_identity_unresolved` · `node_identity_unresolved`) — 분류기는 그 노드에 학습 작업이 없으면 사건을 내지 않고, 조회 실패 · 작업이 여럿이면 `job_id` 없는 1건을 낸다. 12/01 실제 회수에서 학습 중인 노드의 예고 3건이 `moveToSpare`로 복구됐다(`docs/measurements/2026-12-01-spot-reclaim.md` 6절) |
| `fence_evacuate` | `FENCE_AND_EVACUATE` | `evacuateCluster` | 클러스터 펜싱(`devoops/fenced=true`) → 옛 실행 권한 차단. 펜싱 확인은 `devoops/old-execution-stopped=true` 어노테이션만이 아니라 **실제 차단 근거**(세대 +1 반영 · 하트비트 끊김)까지. `evacuateCluster`는 이 행 전용 |
| `refuse` | `NEEDS_CONFIG_FIX` (결과 state `REJECTED`) | 없음 (복구 안 함) | 사용자에게 실패 알림. 분류기가 메모리 부족(2026-11-26, GPU-222) · 학습 코드 오류(2026-12-04, GPU-356) · 분류 모델의 `app` 답(2026-12-08, GPU-191)으로 직접 낸 `refuse`는 재시도 없이 바로 이 상태가 된다. 자동 복구 한도(3회) 초과 · init 종료 코드 5 · 6도 같은 `REJECTED`로 끝난다. Slack은 Mimir 룰 `RecoveryRejected`(MON-STD-25, 2026-11-29 GPU-284, 컨트롤러 지표 `recovery_rejected_total{job_id, reason}`). 자동 재시작이 전부 꺼져 있어 JobSet이 Failed → Kueue Workload 종료 → 쿼터 자동 반납될 것으로 봄(김성모, 미검증). 멈춘 채 안 죽는 Job만 별도 처리 |
| `hold` | `HOLD` | 없음 | 상태 저장 · 알림. Kafka `recovery.action` `type=recovery.held`, Slack은 Mimir 룰 `RecoveryHold`(MON-STD-25, ADR-27). HOLD는 그 사건의 최종 상태이고 자동 재개하지 않는다. 분류 모델이 Pod 종료를 플랫폼 문제로 답하면 `source: pod` · `category: infra` 사건이 이 값으로 온다(2026-12-08, GPU-191). 통신으로 본 Pod 종료는 `category: network` · `restart_in_place`로 온다(조치는 그대로) |
| `none` | `NONE` (결과 state `IGNORED`) | 없음 | 기록만. 컨트롤러는 Kafka에서 읽어도 처리하지 않는다 |

**컨트롤러 액션 이름 (2026-11-11 확인)**: 가운데 열은 K8s 레포 `controllers/recovery-controller/docs/contracts.md`(b017283)의 표와 같다. 11/09에 적어 둔 옛 이름(`RESTART_SAME_CLUSTER` · `RELOCATE_SAME_CLUSTER` · `HOLD_FOR_FENCING` · `REVIEW` · `REJECT`)은 더 이상 쓰이지 않는다(`REVIEW`는 읽을 때 HOLD로 변환). 컨트롤러는 `collector_healthy=false`인 비-site 이벤트를 HOLD로 낮추고, `job_id` · `generation`을 특정하지 못한 신호도 HOLD한다. 분류기 출력(왼쪽 열)은 바뀌지 않는다.

RelocationRequest `action`은 `restartInPlace` · `moveToSpare` · `evacuateCluster` **세 가지뿐이다** (ADR-38, 2026-11-17 v5):
- **`moveToOtherCluster`는 없어졌다.** 예비 소진은 action을 고르는 기준이 아니다. 컨트롤러는 원인만 보고 action을 고르고, 원래 클러스터에 자리가 없을 때 다른 클러스터로 보낼지는 디스패처가 정한다. 다른 클러스터에 배치돼도 action 이름은 바뀌지 않는다. 분류기 출력(왼쪽 열)은 영향이 없다
- **SDC는 이번 프로젝트 범위 밖이다** (ADR-39). v1 `category`에 SDC가 없고, 전용 감지 · HOLD · 롤백 · 다른 클러스터 승격도 만들지 않는다

### 3.2 전달 필드 대응

한송이 4절 "incident_id · job_id · generation · node · gpu_uuid · evidence · action · 룰 버전"과 v1 필드:

| 한송이 필드 | v1 필드 | 비고 |
|---|---|---|
| `incident_id` | `dedup_key` | 같은 사건 묶음 키. 개별 판정은 `event_id`(= trace ID). 재판정(`fault.reclassified`)은 `event_id`가 바뀌고 `dedup_key`는 같다 |
| `job_id` · `generation` · `node` · `gpu_uuid` | 같은 이름 | |
| `evidence` | `raw` + `correlated` + `category` + `confidence` + `source` | 한 필드로 합치지 않는다 |
| `action` | `suggested_action` | 추천. 결정은 컨트롤러 |
| 룰 · 임계값 버전 | **v1: Kafka 메시지 헤더 `rule_version`** | 본문 필드가 없다. 분류기가 헤더에 룰 파일 git SHA(짧은 7자)를 넣고, 컨트롤러가 읽어 판단 기록에 남긴다 (한송이 동의 11/05). 본문 필드 `rule_version` 추가는 김현수와 DB 저장 형식까지 합의한 뒤 v1.1 |

## 4. 컨트롤러가 추천을 바꾸는 경우

| 상황 | 추천 | 컨트롤러의 결정 |
|---|---|---|
| 같은 클러스터에 예비 GPU가 없다 | `isolate_migrate` | 추천을 바꾸지 않는다. `moveToSpare` 그대로 요청하고, 원래 클러스터에 자리가 모자라면 디스패처가 다른 클러스터에 둔다. 어디에도 없으면 복구 큐에서 기다린다 (ADR-38, 3.1절) |
| `confidence`가 낮다 (예: 0.5 미만) | `isolate_migrate` | `hold`로 낮춤 |
| GPU 노드가 사라졌다(`source: node`) | `isolate_migrate` | `RETRY_GROUP`으로 바꿔 노드 고정 없는 `restartInPlace`를 요청한다(격리 없음). `node`가 비면 `hold` (3.1절, 2026-11-27) |
| 이 Job이 이미 복구 중이다 | 무엇이든 | 무시 (중복 처리 방지) |
| VPN 단절인지 AZ 장애인지 아직 모른다 | `fence_evacuate` | `hold` 후 VPN 터널을 우회하는 별도 경로(DynamoDB `heartbeat_at` · progress 갱신, EC2 상태 조회)를 보고 결정. 워커는 프라이빗 서브넷이라 공인망에서 직접 probe할 수 없다. 이 경로도 pfSense · 회선은 VPN과 공유하므로, 조회 자체가 실패하면 하트비트가 멈춘 것으로 보지 않고 `hold`를 유지한다 (MON-STD-18) |
| 분류기가 원인을 나눠 보냈다(`site_evidence.cause`, 2.2절 — 2026-12-09부터 켜짐) | `hold`(`management_path` · `undetermined`) / `fence_evacuate`(`eks`) | 위 행의 하트비트 확인은 잘못된 대피를 막는 안전장치로 그대로 둔다. 분류 결과를 받아도 현재 작업 · 세대 · 권한과 옛 실행 종료 증거를 검증한다(한송이 2026-12-08). `source: site` · `network` · `hold` 조합은 거부 없이 받는다(`collector_healthy: false`면 HOLD 사유는 `collector_unhealthy`로 기록된다). 정상화(`none`) 사건은 기록하고 `IGNORED`로 닫는다 — `recovers_event_id`로 기존 HOLD를 풀지는 않는다(한송이 2026-12-09) |
| 자동 복구를 3번(확정, 한송이 2026-11-26) 다 쓴 뒤 또 같은 에러 | `restart_in_place` | 4번째 요청은 `REJECTED`로 닫는다. 횟수는 컨트롤러만 센다(분류기는 반복이어도 `restart_in_place` 그대로 보낸다). **횟수 초기화**(2026-12-01 GPU-308, K8s `recovery-controller/docs/contracts.md`): 새 세대의 승인 step이 「재개한 step + 체크포인트 간격」 이상이 되면 세대당 한 번 0으로 되돌린다. 간격은 Backend가 `job.submitted`에 싣는 `checkpoint_every_steps`(Backend 1.18.0, 12/01 16:24 뒤 제출분부터)라 그 전에 낸 작업은 초기화되지 않는다. 12/01 17:14 실제 초기화 확인(재개 step 200 → 승인 step 300에서 `retry_count` 1 → 0, 같은 노트 7절) |
| 스트래글러인데 옮길 자리가 없거나 이미 한 번 옮겼다 | `evacuate_preemptive` | `hold` (3.1절. 용량 조회 실패도 `hold`) |
| 스팟 회수 예고인데 `job_id` · `generation` · `node` 중 빈 것이 있다 | `evacuate_preemptive` | `hold` (3.1절) |

## 5. 예시 목록

| 파일 | 장면 | category → action |
|---|---|---|
| `01-hw-xid79-isolate` | Xid 79 (GPU fallen off the bus) + Pod CUDA 오류 | hw → isolate_migrate |
| `02-hw-xid48-reset` | Xid 48 (DBE ECC) | hw → reset_then_migrate |
| `03-app-xid13-restart` | Xid 13 + Pod CUDA 오류 (잘못된 커널) | app → restart_in_place |
| `04-hwwarn-xid63-none` | Xid 63 (페이지 리타이어) | hw_warn → none |
| `05-infra-spot-evacuate` | 스팟 회수 2분 통보 | infra → evacuate_preemptive |
| `06-site-az-fence` | 클러스터 스크레이프 끊김 + 공인망 프로브 실패 | site → fence_evacuate |
| `07-straggler-evacuate` | 랭크 계산 시간이 중앙값의 1.6배로 720초 지속 + 클럭 스로틀. 손해 2,880초 ≥ 2 × 300 → 순절감 2,580초 | straggler → evacuate_preemptive |
| `08-hold-collector-down` | DCGM 필드 230만 바뀜, 로그 경로 죽음 | hw → hold |
| `09-straggler-hold` | 같은 1.6배 · 720초지만 남은 스텝이 적어 손해 240초 < 2 × 300 → 순절감 −60초 | straggler → hold |
| `10-infra-node-lost-isolate` | GPU 노드가 NotReady가 되거나 Node가 지워짐(스팟 회수 · 인스턴스 종료), CPU 노드의 Agent · KSM은 살아 있음 | infra → isolate_migrate |
| `11-app-oom-refuse` | trainer 컨테이너가 메모리 한도를 넘겨 `OOMKilled`로 끝남 | app → refuse |
| `12-network-vpn-hold` | EKS 지표 끊김 + AWS가 본 터널 2개 전부 DOWN + 인스턴스 5대 정상 (`site_evidence.cause: management_path`) | network → hold |
| `13-site-recovered-none` | 12의 클러스터 지표가 다시 도착(끊긴 지 약 9분 30초 뒤). `site_evidence.state: recovered`, 12의 `event_id`를 가리킴 | site → none |

01과 08은 같은 사건이다. 로그 경로가 죽어 DCGM 경로(08, 14:02:40)가 먼저 와서 `hold`, 로그 경로가 살아나 커널 로그(01, 14:02:11)가 뒤늦게 와서 `isolate_migrate`. `ts` 차이 29초 < 45초라 01은 08의 키를 재사용한다. action이 달라졌으므로 새 `event_id`로 나가고, 컨트롤러는 새 사건으로 처리한다.

예시의 `confidence` 값은 자리 표시용이다. 실제 값은 룰 표에서 정한다.

## 6. 확인 필요 (v1 확정 전)

- [ ] (한송이) 3절 · 4절 동작이 컨트롤러 설계와 맞나 — 2026-11-05 확인됨: Kafka `gpu.fault` 소비, 봉투 `occurred_at`=판정 시각 · `payload.ts`=원본 시각 구분, exit 75 이벤트 없음, dcgm 5초는 확정값(±45초 창 전제). 나머지는 매핑표(11/12)와 함께
- [x] (한송이) 스트래글러를 `evacuate_preemptive`로 처리해도 되나, 별도 값(`isolate_straggler` 등)이 필요한가 — 2026-11-16 확정: 별도 값 없이 `evacuate_preemptive` + `straggler_evidence`(조건 미충족은 `hold`, 이때도 evidence 포함 가능). ADR-37 채택, 컨트롤러 정책 스위치 기본 OFF
- [x] (한송이) `refuse`는 컨트롤러가 반복 횟수로 올리는 것만 있나, 분류기가 직접 추천할 경우도 있나 — 2026-11-26 확정: 분류기는 메모리 부족(컨테이너 `OOMKilled` · 종료한 trainer 로그의 `CUDA out of memory`)이 확인될 때만 직접 `refuse`를 낸다. Pod가 빨리 지워져 원인을 모르면 `restart_in_place` — 2026-12-01: 지워져 종료 사유를 못 봐도 그 Pod의 커널 로그 `oom-kill` 줄이 있으면 `refuse`다(12/01 주입에서 재시작으로 빗나가 고침, GPU-222). `raw.log_line`은 그 커널 줄, `node`는 그 줄의 노드
- [x] (한송이) 소프트웨어 `restart_in_place` 재시도 상한 — 2026-11-26 확정: 최대 3회, 한도를 다 쓴 뒤 온 4번째 요청은 `REJECTED`. 횟수는 컨트롤러에서만 관리한다
- [ ] (김현수) DB 컬럼 매핑: `raw` · `correlated`는 JSONB 한 칸으로 충분한가
- [ ] (김현수) `dedup_key` 유니크 제약을 DB에도 걸 것인가
- [x] (한송이 · 김성모) 3.1 매핑표 확인 완료 (2026-11-05): `PLANNED_MIGRATE` · `FENCE_AND_EVACUATE` 신설, `rule_version`은 v1 Kafka 헤더, SDC는 컨트롤러 승격, `moveToOtherCluster` 신설 (→ 둘 다 2026-11-17에 없어짐: ADR-38 · ADR-39)
- [x] (나) 3.1 가운데 열을 컨트롤러 contracts.md(K8s b017283) 기준으로 갱신 (2026-11-11): `evacuate_preemptive` → `QUARANTINE_AND_RETRY`(`PLANNED_MIGRATE` 보류), 옛 이름 주의문 삭제. `moveToOtherCluster` 행은 11/09부터 있음(11/11 회의 A0-1 확인 요청에 대한 답)
- [x] (김성모) `moveToOtherCluster` 시나리오 10 실행 확인 — 해당 없음 (2026-11-17): ADR-38로 action이 없어지고 ADR-39로 SDC가 범위 밖이 됨
- [x] (한송이 · 김현수) 컨트롤러 중복 제거 기준 — 2026-11-17 한송이 확인: 컨트롤러는 `event_id`로만 중복을 판정하고 `dedup_key`는 쓰지 않는다. 재판정은 새 `event_id` + 같은 `dedup_key`로 내면 새 사건으로 처리되므로 현수 안건 7 "dedup_key로 거르면 재판정을 놓침"은 생기지 않는다. 2.1절을 이 기준으로 고침(같은 사건 묶기는 분류기 책임)
- [ ] (김성모) `refuse` 때 쿼터 자동 반납 실제 확인 (JobSet Failed → Workload 종료)
- [x] (한송이) `site_evidence` 계약(2.2절) — 2026-12-09 확정: `undetermined`는 `hold`(원인을 모르면 자동 대피를 시작하지 않는다) · 정상화는 `gpu.fault`의 `source: site` · `none` 사건으로 받는다(컨트롤러는 기록 · `IGNORED`, HOLD 자동 해제에는 쓰지 않는다) · 칸 이름과 값은 2.2절 그대로(근거 보존용) · `site` · `network` · `hold` 조합 수신 가능
- [ ] (김현수) 수집기가 `site_evidence`를 거부 없이 저장하는지 · 정상화(`none`) 사건이 장애 집계(`v_incidents`)에 새 건으로 잡히지 않는지
