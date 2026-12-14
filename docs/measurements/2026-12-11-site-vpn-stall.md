# 사이트 장애 · VPN 터널 끊기 4회 · 학습 멈춤 오탐 · 수집기 거부 알림 (2026-12-11, GPU-220 · GPU-284 · GPU-407)

- 측정: 2026-12-11 13:03 ~ 17:16 KST. EKS `eks-a`(10:07) · `eks-b`(11:56)는 오늘 새로 만듦, 각각 CPU `t3.large` 1 + GPU `g4dn.xlarge` 5대(학습 4 · 예비 1). `eks-c`는 없음(펜싱)
- 새로 만든 클러스터라 개인 역할(`DevOopsMonitoringOperator` · `DevOopsGpuFaultOperator`) 접근 등록이 빠져 kubectl이 `Unauthorized` → 기현이 13:31에 다시 등록. 켤 때마다 자동 등록되게 해 달라고 요청함(IaC `terraform/modules/eks/access.tf`에는 admin · runner · onprem만 있다)
- 운영 버전: 분류기 1.78.1(1절) → 1.78.4(14:28, 3.2절) → 1.78.5(15:24, 3.3절 이후). 복구 컨트롤러 2.39.0(1절) → 2.39.4(16:25:45, `vpn_hold` 켬, 3.4절). 디스패처 2.39.1 · relocator 2.37.0
- 작업은 master1 투입기(실험 `taerim-23` ~ `taerim-28`). 찬경의 2랭크 작업 `63ea2c9d`가 eks-a에서 계속 돌고 있어 VPN 시험에 같이 걸렸다
- 시각 출처: 분류기 로그(`event.published` · `site.still_down` · `site_recovered.waiting_tunnel` · `recheck`), Mimir `ALERTS` · `train_current_step` · `site_evidence_*`(10 ~ 15초 간격 조회라 그만큼 늦게 잡힌다), 복구 기록(DynamoDB `devoops-prod-recovery`)

## 1. 사이트 장애 — 인스턴스 종료 (README ⑤ 변형, 개인 권한으로 직접)

대상 = 2랭크 `0313f703`(`taerim-25`, eks-b). eks-a에 2장이 비게 하려고 4랭크(`taerim-23`)로 eks-b를 채운 사이에 2랭크 채움 작업(`taerim-24`)을 eks-a에 놓고, 4랭크를 내린 뒤 대상을 eks-b에 올리고 채움을 내렸다.

| 시각 | T0 기준 | 일어난 일 |
|---|---|---|
| 13:42:50 ~ 53 | | eks-b ASG 3개(cpu · gpu-spare · gpu-training) `suspend-processes --scaling-processes Launch` |
| 13:42:53 | 0 | 인스턴스 6대 종료(CPU 1 · 예비 1 · 학습 4) |
| 13:43:13 | + 20초 | `site_evidence_instances_running{eks_cluster="eks-b"}` 0 (터널 2/2 UP 그대로) |
| 13:44:20 | + 1분 27초 | `RecoveryHeartbeatStale` pending → 13:45:27 firing (Slack 1건) |
| 13:45:04 | **+ 2분 11초** | `FailoverSiteDown` → 사건 `site` · `fence_evacuate` (`af487ecef79e21c2f3770fa8a892d852`, `site_evidence.cause: eks`, AWS 조회 13:44:50) |
| 13:45:2x | | 컨트롤러 `FENCE_AND_EVACUATE` |
| 13:49:35 | **+ 6분 42초** | eks-a 세대 2 첫 step → `RECOVERED` |
| 13:49:54 ~ 58 | | ASG `resume-processes` → 13:51:19 노드 6대 Ready → 13:52:44 펜싱 자동 해제 |

- **첫 사건부터 원인 `eks` · 대피.** AWS 반영이 20초라 감지(2분 11초)보다 훨씬 빠르다 → 처음 `hold`로 나갈 걱정은 없다
- 새 세대까지 6분 42초 = 12/08(원인 구분 전) 6분 22초 ~ 7분 42초와 같은 범위. 원인 구분이 복구를 늦추지 않았다
- `FailoverSiteRecovered`(eks-b)는 울렸지만 작업이 이미 세대 2로 옮겨져 분류기가 정상화를 내지 않았다(설계대로)

## 2. VPN 터널 끊기 — 분류기 버그 3개를 찾은 과정 (README ⑬, 기현이 pfSense에서)

이때 컨트롤러의 `vpn_hold`는 꺼져 있었다(Gitops 설정에 항목 없음 → 기본 꺼짐). **끊긴 동안 학습은 멈추지 않았다**(밀려 들어온 지표로 step이 일정하게 오름, 세대 그대로). HOLD는 기록만이다.

### 2.1 첫 끊김(≈ 13:56) · 재끊김(14:02:44), 분류기 1.78.1

| 시각 | 일어난 일 |
|---|---|
| 13:56:05 | eks-a 마지막 지표(알람 `event_ts`) |
| 13:57:59 | AWS 터널 0 |
| 13:58:34 | 사건 2건 `network` · `hold`: `0313f703` → `0f999a645f7553c7e0fdbaa1d24a83a3`, `63ea2c9d` → `58c8caa0cdf9a40151f2c5f234da18d1` → HOLD `collector_unhealthy`, Slack `RecoveryHold` 2건(13:59:53) |
| ≈ 14:01:50 | 회선 복구 · 지표 복귀 |
| 14:02:21 | 정상화 2건 — **`vpn_tunnels_up: 0`이 실림(AWS 조회 14:02:02는 아직 0)** → 컨트롤러 `IGNORED` `vpn_recovery_evidence_invalid` (**버그 ①**) |
| 14:02:44 | 기현이 다시 끊음. 알람 `event_ts` 14:02:35 = 정상화 키(14:01:50)와 45초 차 → `hold`가 중복 제거 창 안이라 **사건이 안 나감**, 분류기가 이 끊김을 기억하지 못해 다음 정상화도 없음 (**버그 ②**) |
| 14:03:14 · 14:04:14 | AWS 터널 1 → 0 |
| 14:09:43 | 관리자 화면 「VPN 상태 재확인」(`0313f703`) → `still_down` ✓ |
| ≈ 14:11 · 14:13:00 | 회선 복구 · AWS 터널 2 |
| 14:13:42 · 14:14:24 | 버튼 2번 → 정상화 발행 → 14:14:04 · 14:14:43 원래 HOLD 2건 `management_path_recovered_without_restart` |

- 원인 ①: 컨트롤러(`vpn_hold.py` `recovered()`)는 `vpn_tunnels_up > 0`을 실은 정상화만 받는다. 분류기는 지표가 돌아오는 즉시 냈고, AWS의 터널 UP 반영은 지표보다 약 80초 늦다(14:01:50 → 14:03:14). 12/10에 HOLD가 안 닫힌 것도 같은 원인일 수 있다
- 원인 ②: 정상화와 끊김이 같은 키 코드 `site`를 썼고, `dedup.py`는 `hold`를 창(±45초) 안 어떤 판정과도 중복으로 본다
- 버튼 경로는 처음부터 `site_back`(터널 1개 이상 UP)을 확인해서 문제가 없었다

### 2.2 v1.78.4 뒤 (끊김 14:48:36 · 붙음 15:00:06)

| 시각 | 일어난 일 |
|---|---|
| 14:50:49 | 사건 2건 `network` · `hold` (+ 2분 13초): `14314f5144879648a3d18c65e43bdb8c` · `738a77dc979c51f2b243b77af7700f0e` |
| 15:01:22 | **같은 단절의 `hold`가 또 나감**(`ae12f28944340726b6b29bb815050e37` · `d6c7e49098bb75761b5aa0fba3823f1a`): 회선이 붙으며 Agent가 밀린 표본을 채우는 동안 `FailoverSiteDown`이 계속 울리고 `event_ts`(마지막 표본 시각)만 14:48:20 → 14:57:05로 밀려 새 키가 됐다. 분류기 기억이 둘째 사건으로 바뀜 (**버그 ③**) |
| 15:01:37 | `site_recovered.waiting_tunnel` (AWS 터널 0) — **①의 수정이 동작** |
| 15:01:48 | AWS 터널 2 |
| 15:03:36 | 정상화 2건(키 `…\|site_recovered\|…`) → 둘째 HOLD만 `management_path_recovered_without_restart`, **처음 HOLD 2건은 남음** |

### 2.3 v1.78.5 뒤 (끊김 15:27:12 · 붙음 15:31:29) — 통과

| 시각 | 기준 | 일어난 일 |
|---|---|---|
| 15:28:08 | 끊김 + 56초 | AWS 터널 0 |
| 15:29:34 | 끊김 + 2분 22초 | 사건 2건: `921a50f7`(`taerim-26`) → `28205200a1c6de1bce551e295594113d`, `63ea2c9d` → `c4af7c11e36fb76c180a51d6a7f9fde9`. Slack `RecoveryHold` 2건(15:30:15) |
| 15:31:34 | 붙음 + 5초 | `site.still_down` 2건 — 같은 단절을 다시 안 냄(③ 수정) |
| 15:32:05 | 붙음 + 36초 | 정상화 2건, 처음 사건을 가리킴 |
| ≈ 15:32:20 | 붙음 + 약 50초 | 처음 HOLD 2건 `management_path_recovered_without_restart` — **버튼 없이** |

이번에는 AWS 반영이 빨라 「터널 UP 대기」 없이 바로 정상화가 나갔다(대기는 2.2에서 확인).

### 2.4 `vpn_hold` 켠 뒤 (Gitops #192, 컨트롤러 2.39.4 · 16:25:45, 끊김 16:35:11 · 붙음 16:58:21)

대상 = `06370b40`(`taerim-28`, 시작 직후) + 찬경 `63ea2c9d`. 찬경에게 미리 못 알렸다(끊김이 예정보다 빨랐다).

| 시각 | 일어난 일 |
|---|---|
| 16:35:28 | AWS 터널 0 |
| 16:37:34 | 사건 2건 `network` · `hold`: `b6c72979e1e42400861e2711d21d0ad0`(`06370b40`) · `06eb68ad017b176a902c163b851b081d`(`63ea2c9d`) |
| 16:37:55 ~ 16:38:04 | HOLD 사유 **`vpn_management_path_down`**(`collector_unhealthy`에서 바뀜), `vpn_stop_requested: true` |
| ≈ 16:37:30 ~ 16:38:00 | **두 작업 실제로 멈춤**(마지막 step 100 · 21389) ✓ |
| 16:39:34 | `site.still_down` 2건 |
| 16:59:33 | AWS 터널 2 |
| 17:00:49 | 정상화 2건 → `vpn_recovery_linked`로 원래 HOLD에 연결 ✓, `vpn_stable_since` 17:02대 |
| 17:00 ~ 17:10 | **재시작으로 안 넘어감**: 원래 HOLD가 `vpn_stop_pending: true` · `evidence_input_error: true`로 남음, 컨트롤러 로그에는 HOLD 전환 2줄뿐 |
| 17:11:18 · 17:12:15 | 버튼 2번 → 새 정상화 |
| 17:14 | 두 HOLD `REQUESTED` · `GENERATION_ADVANCED` |
| 17:16:03 · 17:16:28 | 세대 2 첫 step(`63ea2c9d`는 21389 → 21316부터, 약 70 step 다시) → `RECOVERED` |

- **멈춤은 동작, 자동 재시작은 안 됨.** 컨트롤러 `vpn_hold.py:254` `recovered()`는 정상화 관측 뒤 300초(`fresh()`) 안만 믿는다 → 이 안에 재시작으로 못 넘어가면 그 뒤로는 멈춘 채 남는다(분류기는 정상화를 한 번만 낸다). 17:02 ~ 17:05 사이에 못 넘어간 이유는 모른다(`evidence_input_error`와 관련 있는지) → 송이에게 물음(12/11, 답 대기)
- 지금 상태로는 실제 VPN 장애 때 학습이 멈춘 뒤 사람이 버튼을 눌러야 다시 돈다

## 3. 분류기 수정 (모두 운영 반영)

| 버그 | 고친 것 | develop PR | 운영 |
|---|---|---|---|
| ① 정상화가 AWS 터널 UP 전에 나감 | `management_path` hold의 정상화는 `site_back`(버튼과 같은 기준) 뒤에만, 아니면 `site_recovered.waiting_tunnel` 로그 · 재전송 때 다시 | #469 | v1.78.4 (main #470) |
| ② 45초 안 재끊김이 정상화와 중복 | 정상화 `dedup_key` 코드를 `site_recovered`로 분리(학습 멈춤 `stall`과 같은 방식). 컨트롤러 · Data 022 · Backend · Frontend는 키 코드 칸에 의존 안 함 확인 | #469 | v1.78.4 |
| ③ 붙는 동안 밀린 `event_ts`로 같은 단절 hold 또 나감 | 정상화 전인 VPN 단절(`management_path`)이 있는 작업 · 세대에는 다시 안 냄(`site.still_down`). EKS 장애는 처음 `hold`(작업 상태 못 읽음) 뒤 대피로 바뀌어야 해서 막지 않음(#473, 보안 검토 지적) | #471 · #473 | v1.78.5 (main #472) |

설계 정본 `docs/classifier.md` 10절, 키 규칙 `docs/fault-event.md` 2.1절.

## 4. 학습 멈춤(`stall`) 오탐 시험 (GPU-284)

`FailoverTrainingStalled` 조건 = step 90초 무변화(+ `for: 15s` → 실제 약 105초) · 표본 계속 들어옴 · 직전 5분에 3번 이상 변화. 그래서 일정하게 긴 step은 안 울리고, **빠르게 돌다가 105초 넘게 쉬는 학습**만 오탐 대상이다.

작업 `f3008f9d`(`taerim-27`, eks-b, 2랭크): 기본 `train.py`에서 `loss_fn`만 바꿔 **세대 1에서만** 200번째 호출에 60초, 400번째에 150초 쉬게 했다(가짜 eval).

| 시각 | 일어난 일 |
|---|---|
| 15:54:48 ~ 15:55:48 | 60초 쉼 → **알람 없음** ✓ |
| 16:01:04 | 150초 쉼 시작 |
| 16:03:04 | `FailoverTrainingStalled` → 사건 `app` · `restart_in_place` (`5235d8d5ea41721907439138304569fe`, 키 `…\|stall\|…`) |
| 16:03:29 | 컨트롤러 `RETRY_GROUP`(`training_stalled`) → `OLD_RUN_STOPPED` — 쉼이 끝나기 5초 전에 내림 |
| 16:05:17 | 세대 2 첫 step(step 400 → 약 305부터, 약 95 step 손실) → `RECOVERED` |

- **결론: step이 105초 넘게 안 오르는 정상 구간(eval · 동기 저장 · 마지막 승인 대기 등)이 있는 학습은 재시작된다.** 우리 기본 학습은 이런 구간이 없어 11/23 ~ 12/08 기록에서 오탐 0
- 후속(사용자 결정 12/11 = trainer가 표시): 현수 제안 = 기존 `train_stage`를 넓힘(`ckpt.busy("eval")` → `stage="eval"`, `train_stage_since_seconds`), 다음 주 초 `devoops_ckpt` PR. 우리 쪽 = 룰에 「지난 90초 내내 모든 랭크가 `train` 단계」 조건 + **바쁨 30분 넘으면 Slack 경고만(자동 재시작 없음)** + 「학습」 대시보드 「작업 요약」 · 「단계」 패널에 `eval`. 동기 저장 · 승인 대기(`checkpoint` · `finalize`)는 지금도 나오는 단계라 룰만 바꾸면 바로 막힌다

## 5. 수집기 거부 알림 Slack 미수신 (GPU-407)

- 현수 시험(12:06): Grafana 규칙 `CollectorEventRejects`는 발화하는데 Slack이 안 옴. Grafana 로그 매분 `Sending alerts to local notifier`, `GET /api/v1/ngalert` = `alertmanagersChoice: internal`(저장된 설정 없음). 데이터소스 `handleGrafanaManagedAlerts: true`만으로는 부족하다(Grafana 13.3 문서: 알림 설정의 전송 대상도 켜야 함, 파일 프로비저닝 없음)
- 수정: `values/grafana.yaml` `lifecycleHooks.postStart`가 뜰 때마다 API로 `external`을 맞추고 결과를 로그 한 줄(`postStart(GPU-407) … http=201 … external`)로 남김. 인증은 `curl -K -` 표준 입력(#465 · #467 → main #466 · #468, v1.78.2 · v1.78.3)
- 현수 재시험: Grafana 발화 13:03:40 → #alerts-gpu 13:04:25 「수집기 사건 거부」 1건 → 해결 뒤 RESOLVED 없음(13:19 채널 확인)

## 6. 남은 것

- 컨트롤러 `vpn_hold` 자동 재시작(2.4절) — 송이 답 뒤 터널 1회 더
- 화면 이름표: VPN HOLD 해제가 「미실행」, 정상화가 「장애 감지」, 분류 보류가 「보류 사유 미기록」으로 보임(Frontend `presentation.ts`) — 송이에게 표로 전달
- 학습 멈춤 바쁨 표시 — 현수 PR 뒤 룰 · 대시보드
- 실제 스팟 회수가 나면 `spot.grouped`(v1.78.1, 여러 노드 회수 → 사건 1건) 확인
- 2.2절 처음 HOLD 2건(`14314f51…` · `738a77dc…`)은 HOLD로 남아 있다. `vpn_hold`가 켜진 지금 버튼을 누르면 끝난 세대에 재시작이 걸릴 수 있어 그대로 둔다
