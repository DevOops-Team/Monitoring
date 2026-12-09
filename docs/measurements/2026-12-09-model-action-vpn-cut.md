# 모델 조치 연결 실제 확인 2건 + VPN 터널 끊기 + 성모 시험 되짚기 (2026-12-09, GPU-191 · GPU-220)

- 측정: 2026-12-09 15:31 ~ 17:55 KST. EKS `eks-a` · `eks-b`(14:27부터, 각각 CPU 1 + GPU `g4dn.xlarge` 5대 = 학습 4 · 예비 1). `eks-c`는 17:27에 따로 떴고 이 노트의 시험과는 무관하다
- 운영 버전: 분류기 1.76.1 ×2(모델 조치 · 사이트 원인 구분 · 재조회 모두 켜짐), 모델 서버 `classifier-model` 1.68.0(가중치 `classifier-model-a3f82561`), 복구 컨트롤러 2.34.x(`mode: execute`. 시험 중의 정확한 버전은 확인하지 않았다. 17:45부터 2.34.4)
- 1절은 성모의 R 시나리오(주입 · 진행은 성모)를 지표 · 사건만으로 되짚은 것이다. **주입 종류는 사건 모양으로 본 추정**이고 시각은 명령 시각이 아니라 신호 시각이다. 시나리오 이름(R1 · R2 · R3 · R1 짧은 판 · R3 짧은 판)은 master1 투입기 기록의 파일 이름에서 확인했다
- 2 ~ 4절은 우리 시험이다. 작업은 master1 투입기(실험 `taerim-12` ~ `taerim-14`), 주입은 README ⑪(S3 권한 회수) · ⑬(VPN 단절)과 틀린 `train.py`(12/08 4절의 `ValueError` 판)
- 시각 출처: Loki의 원인 줄, 분류기 로그(`event.published` · `model.verdict` · `model.applied`), Mimir `train_current_step`(5 ~ 10초 간격) · `ALERTS`(5 ~ 15초 간격이라 알람 시각은 그만큼 늦게 잡힌다), 복구 기록(DynamoDB `devoops-prod-recovery`)

## 1. 성모 시험 되짚기 (15:31 ~ 16:37)

| # | 주입 (신호 시각) | 작업 · 클러스터 | 분류기 사건 (발행까지) | 컨트롤러 | 새 세대 첫 진행 | 결과 |
|---|---|---|---|---|---|---|
| 1 | 프로세스 kill -9 (15:40:55) | `a866b57a` eks-a | `app` · `restart_in_place` (46초) | `RETRY_GROUP` 제자리 재시작 | + 2분 48초 | 복구 |
| 2 | 노드 2대 동시 소실 (15:50:19) | `ab332a24` eks-b | `infra` · `isolate_migrate` 2건 (45초) | `RETRY_GROUP`(고정 해제) | + 5분 34초 | 복구 |
| 3 | Xid 79, GPU 2장 (16:01:45) | `6b888438` eks-a | `hw` · `isolate_migrate` 2건 (19초) | `QUARANTINE_AND_RETRY` → eks-b | + 2분 48초 | 복구 |
| 4 | 프로세스 kill -9 (16:15:36) | `70019be8` eks-a | `app` · `restart_in_place` (57초) | `RETRY_GROUP` | + 3분 27초 | 복구 |
| 5 | 프로세스 kill -9 (16:18:12) | `956d67ec` eks-b | `app` · `restart_in_place` (39초) | `RETRY_GROUP` | + 3분 51초 | 복구 |
| 6 | Xid 79, GPU 1장 (16:31:15) | `94aaaf9d` eks-a | `hw` · `isolate_migrate` (19초) | `QUARANTINE_AND_RETRY` → eks-b | + 2분 58초 | 복구 |
| 7 | 실제 스팟 회수로 노드 소실 (16:35:19) | `94aaaf9d` 세대 2, eks-b | `infra` · `isolate_migrate` (45초) | HOLD `operation_error` | — | 복구 안 됨 |

- **주입 6건은 모두 복구됐다.** 발행까지 19 ~ 57초, 새 세대 첫 진행까지 2분 48초 ~ 5분 34초
- **2 · 3번의 둘째 사건은 HOLD `another recovery holds job lock`** — 같은 작업의 첫 사건이 복구를 잡고 있어서다
- **일괄 중단 5번(15:45 · 15:56 · 16:06 · 16:22 · 16:25쯤)에서 사건 0건.** `FailoverPodExit`는 울렸고 분류기는 `STOPPED`를 보고 버렸다
- **모델**: 종료 사건 3건(1 · 4 · 5번) 모두 `none` 1.00 · 단서 `killed` → `model.applied` `unchanged`. 응답 12.7 ~ 20.9초. 1번은 발행 46초 중 약 20초가 모델 대기(상한 20초)다
- **7번**: 6번으로 eks-b에 옮겨 간 지 1분 뒤 그 노드(`ip-172-28-89-230`)가 실제로 회수됐다. 분류기는 노드 소실과 작업 실패를 묶어 1건을 냈고, 컨트롤러가 `operation error: CLAIMED (AccessDenied)`로 멈췄다. 어떤 호출이 거부됐는지는 복구 기록에 없다(컨트롤러 쪽에서 볼 것)
- 스팟 예고는 eks-b에서 16:21 · 16:29 · 16:33 세 번. 16:21 건만 작업(`956d67ec`)이 있어 `evacuate_preemptive`가 나갔고, 직후 사용자 중단이라 컨트롤러가 `IGNORED`(`user_stop`)로 닫았다

## 2. 모델 조치 연결 실제 확인 (GPU-191)

모델의 답이 실제 사건의 조치를 바꾼 첫 두 건이다. 12/08까지는 같은 주입에서 모델이 원인을 알아도 사건은 재시작으로 나갔다.

| # | 주입 | 작업 | 원인 시각 | 모델 | 발행 (원인 기준) | 룰이 내려던 것 → 나간 것 | 컨트롤러 |
|---|---|---|---|---|---|---|---|
| 1 | 학습 도중 `ValueError`(131번째 step) | `12713703` eks-a, 2랭크 | 16:58:59 | `app` 0.9994 · 12.9초 | 16:59:48 (+ 49초) | `app` · `restart_in_place` → **`app` · `refuse`** | `REJECTED`(`NEEDS_CONFIG_FIX`) 17:00:15 |
| 2 | S3 권한 회수(거부 정책이 붙은 채 제출) | `ee019cca` eks-b, 4랭크 | 17:10:01 | `infra` 0.9919 · 1.1초 | 17:10:51 (+ 50초) | `app` · `restart_in_place` → **`infra` · `hold`** | HOLD `classifier_hold` |

- **두 건 다 재시작 0회**(세대 2 없음), 사건은 1건씩. `classifier_model_applied_total`은 하루 합계 `applied` 2 · `unchanged` 3 · `late` 0
- 1번: Backend `GET /api/jobs/12713703/incidents`에 `origin: user` · `app/refuse`와 예외 줄(`ValueError: warmup_scale: step 131 is past warmup 130 …`)이 나온다. Slack `RecoveryRejected`(`classifier_refuse`)
- 2번: 제출 17:09:36 → `ckpt-init` 403(`HeadObject … Forbidden`, `transient: false`) 17:10:01. 거부 정책 `gpu191-deny-s3`는 `devoops-prod-eks-b-trainer-role`에만 붙였다(eks-a에 다른 학습이 있었다). 붙이기 · 떼기는 기현, 17:18에 두 역할 모두 `training-data-access`만 남은 것을 확인했다
- 작업을 eks-b로 보내려고 GPU 4장으로 제출했다(eks-a의 빈 학습 노드가 2대뿐이었다)

### 찾은 것: 같은 장애에 `RecoveryHold`가 2건

2번에서 컨트롤러가 403을 직접 보고 낸 HOLD(`init_non_transient_failure`, 17:10:24쯤 firing)와, 50초 뒤 분류기 `hold` 사건으로 한 번 더 기록한 HOLD(`classifier_hold`, 17:11:09쯤)가 따로 세어져 Slack 알림이 2건 왔다. 작업이 두 번 멈춘 것은 아니고 기록 · 알림만 겹쳤다. 12/08까지는 분류기가 이 경우에 재시작 권고를 냈고 컨트롤러가 조용히 막아 1건이었다.

같은 날 송이가 컨트롤러에서 고쳤다(K8s PR #174, 2.34.4, 17:45 배포): 같은 클러스터 · 작업 · 세대의 init 실패와 분류기 `infra` · `hold` 사건은 먼저 기록된 HOLD에 연결하고(`IGNORED` · `related_hold_evidence` · `related_event_id`), `recovery_hold_total`은 다시 올리지 않는다. 분류기 변경은 없다. **고친 뒤의 실제 확인(알림 1건)은 아직이다.**

## 3. VPN 터널 끊기 (GPU-220, README ⑬ 첫 실행)

기현이 pfSense에서 IPsec 터널 2개를 약 5분 끊었다. 대상 작업은 eks-a의 `0f643efc`(YOLO 시연 학습, 2랭크) 하나였다.

| 시점 | 시각 | T0 기준 |
|---|---|---|
| 터널 끊음(기현) | 17:18:24 | T0 |
| AWS 표시 `site_evidence_vpn_tunnels_up` 2 → 1 | 17:19:14 | + 50초 |
| `FailoverSiteDown` firing(eks-a · eks-b) | 17:20:20 | + 116초 |
| AWS 표시 1 → 0 | 17:20:30 | + 126초 |
| 사건 `network` · `hold`, `site_evidence.cause: management_path`(터널 0/2 · 인스턴스 6대 정상) | 17:20:34 | + 130초 |
| 컨트롤러 HOLD `collector_unhealthy` → Slack `RecoveryHold` | 17:20:54 | + 150초 |
| `FailoverSiteRecovered` firing | 17:23:54 | — |
| AWS 표시 0 → 1 → 2 | 17:23:59 → 17:24:14 | — |
| 사건 `site` · `none`, `state: recovered` · `job_running: true` · `recovers_event_id` = 위 사건 | 17:24:04 | — |

- **대피하지 않았다.** 컨트롤러는 HOLD만 기록했고 학습은 끊긴 동안 계속 돌았다(17:14 step 9,471 → 17:24 step 10,383, 45초 넘는 정지 없음). 끊긴 구간의 지표는 살린 뒤 빈틈 없이 들어왔다
- **정상화 사건은 컨트롤러가 `IGNORED`로 기록만 한다**(송이 12/09 답과 같다). 그래서 **HOLD `collector_unhealthy`는 정상화 뒤에도 남는다** — `RecoveryHold`가 17:25:49까지 울렸다
- **AWS가 둘째 터널을 DOWN으로 바꾸는 데 126초**, 사건 발행 4초 전이다. 조금만 늦으면 첫 사건의 원인이 `undetermined`다(조치는 같은 `hold`)
- 살린 시각은 기현에게 받지 못했다. AWS 표시로는 17:23:59
- **eks-b는 확인하지 못했다.** 대상으로 올린 작업 `f47edd0b`를 터널을 끊기 약 1분 전에 제출해 학습이 시작되기 전에 끊겼고, 분류기는 eks-b에서 작업 0개로 봤다(`site.no_jobs`). 끊긴 동안 대기열에 있었고 끝난 뒤 중단했다

## 4. 그 밖에 본 것

- **17:44 ~ 17:50 세 클러스터 동시 스팟 회수**: eks-b 6 → 1대, eks-a 6 → 2대, eks-c 6 → 1대. 예고는 IMDS로 실제 들어왔다(진짜 회수인지 누가 넣은 것인지는 지표로 구분하지 못했다). `0f643efc`는 첫 예고(17:44:34)로 세대 2 이전을 시작했으나 그 노드도 예고(17:47:50) · 소실(17:50:04)돼, 뒤 사건 2건이 HOLD `old_placement_pending`으로 끝나고 세대 3이 없다. 첫 복구 기록은 `RESUMING`(`training progress evidence required`)에 멈췄다. 분류기 사건 3건은 작업 ID가 채워져 예고 · 소실 시각에 나갔다. 터널 시험의 HOLD가 첫 이전을 막은 흔적은 없다. 컨트롤러 2.34.4 배포(17:45)와 시각이 겹친다(영향은 확인하지 않았다)
- **`train_step_seconds_count`로 진행을 보면 틀린다**: `phase` 라벨이 `warmup`에서 `steady`로 바뀌면 `max by` 값이 한동안 그대로라 멈춘 것처럼 보인다(이번에 `0f643efc`를 300초 정지로 잘못 읽었다가 로그로 바로잡음). 진행은 `train_current_step`으로 본다
- **`devoops.site/admin`이 느리게 열림**: `/admin`이 `http://devoops.site:8080/login`(내부 포트가 붙은 절대 주소)으로 넘기고, 그 주소의 HTTPS는 안 열린다. 브라우저가 HTTPS를 먼저 시도하다 기다리는 것으로 추정(브라우저 재현은 안 함). Backend 관리자 API는 0.02 ~ 0.04초였다. 찬경에게 전달

## 5. 못 본 것 · 남은 일

- 2절의 HOLD 중복을 고친 뒤(2.34.4) S3 403 한 번 더: `RecoveryHold` 1건 · 뒤 사건 `IGNORED` · `related_event_id`
- 인스턴스 종료 → `eks` → 대피(CPU 노드까지 죽이고 충원을 멈춰야 해서 성모의 전체 장애 방식이 필요하다)
- 터널 끊기를 eks-b에 작업이 도는 상태로(작업은 끊기 6분 이상 전에 제출) · 주 · 대기 pfSense 둘 다 해당하는지
- `stall` 통신 버리기 1건 → 켜기 · HOLD 재조회 종단 1건(송이와 같이)
- 7번 HOLD의 `AccessDenied`가 어느 호출인지(송이 · 기현)
- 터널 시험 뒤 남는 HOLD `collector_unhealthy`를 어떻게 닫을지(정상화 사건으로는 안 풀린다)
