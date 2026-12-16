"""HOLD 사유 코드별 한글 설명과 확인 명령 틀 (GPU-432). 표준 라이브러리만 쓴다.

사유 코드의 원본은 복구 컨트롤러 recovery/hold_reason.py다(K8s 레포). 거기에 코드가 생기면 여기에도 넣는다.
룰 recovery.yml의 RecoveryHold 문구에 있는 코드가 여기 없으면 test_bot.py가 실패한다.
명령 틀의 빈칸: $job_id · $event_id. 값이 없는 빈칸이 든 명령은 답글에서 뺀다.
알람의 cluster 라벨은 컨트롤러가 있는 관리 클러스터라 작업이 도는 EKS를 알 수 없다 → 틀에 클러스터 빈칸을 두지 않는다.
"""
from string import Template

# (이름, 어디서 돌리는지, 명령 틀)
COMMON = [
    ("컨트롤러 기록 (멈춘 단계 · 기다리던 증거)", "관리 클러스터",
     "kubectl -n platform exec deployment/recovery-controller -c controller -- "
     "python /app/tools/inspect_holds.py --job-id $job_id"),
    ("복구 기록 원본", "AWS CLI",
     "aws dynamodb get-item --region us-east-2 --table-name devoops-prod-recovery "
     "--key '{\"pk\":{\"S\":\"event#$event_id\"}}'"),
    ("컨트롤러 로그", "LogQL",
     '{k8s_cluster_name="onprem-manager", service_name="controller"} |= "$job_id"'),
]

CHECKS = {
    "init": [
        ("체크포인트 내려받기 로그", "LogQL",
         '{k8s_cluster_name=~"eks-.+", service_name="ckpt-init"} | k8s_pod_name=~"job-$job_id.*"'),
    ],
    "trainer": [
        ("학습 로그", "LogQL",
         '{k8s_cluster_name=~"eks-.+", service_name="trainer"} | k8s_pod_name=~"job-$job_id.*"'),
        ("학습 진행", "PromQL", 'train_step_seconds{job_id="$job_id"}'),
    ],
    "pods": [
        ("Pod 상태 · 노드", "작업이 도는 EKS", "kubectl -n training get pods -o wide | grep $job_id"),
    ],
    "fencing": [
        ("펜싱 기록 (세대 · 소유자 · 하트비트)", "AWS CLI",
         "aws dynamodb get-item --region us-east-2 --table-name devoops-prod-fencing "
         "--key '{\"job_id\":{\"S\":\"$job_id\"}}'"),
        ("하트비트 경과", "PromQL", 'recovery_fencing_heartbeat_age_seconds{job_id="$job_id"}'),
    ],
    "classifier": [
        ("분류기 판정 로그", "LogQL",
         '{k8s_cluster_name="monitoring", service_name="pod"} '
         '| kubernetes_container_name="classifier" |= "$event_id"'),
        ("사건 trace", "모니터링 클러스터",
         'kubectl get --raw "/api/v1/namespaces/monitoring/services/'
         'tempo-query-frontend:3200/proxy/api/traces/$event_id"'),
    ],
    # 두 값을 따로 본다: 나누면 VPN이 없을 때(EKS를 내린 상태) 0/0 = NaN이라 단절과 구분이 안 되고,
    # `a or b`는 라벨이 같은 쪽을 버려 한 값만 나온다
    "site": [
        ("VPN 터널 (올라온 수 · 전체)", "PromQL",
         '{__name__=~"site_evidence_vpn_tunnels_(up|total)"}'),
        ("EKS 인스턴스 (실행 중 · 이상)", "PromQL",
         '{__name__=~"site_evidence_instances_(running|impaired)"}'),
    ],
    "collector": [
        ("수집 Agent 생존", "PromQL", 'up{job="prometheus-agent"}'),
    ],
    "straggler": [
        ("랭크별 계산 시간", "PromQL", 'train_rank_compute_seconds{job_id="$job_id"}'),
    ],
    "relocation": [
        ("기존 재배치 요청의 조치 (spec.action)", "관리 클러스터",
         "kubectl get relocationrequests.scheduling.devoops.site -A "
         "-o custom-columns=NAME:.metadata.name,JOB:.spec.jobRef,ACTION:.spec.action | grep $job_id"),
    ],
    "holds": [
        ("이 작업의 HOLD 누적", "PromQL", 'recovery_hold_total{job_id="$job_id"}'),
    ],
}

_UNKNOWN = ("컨트롤러가 정해진 사유로 분류하지 못한 보류입니다. 영문 원문은 컨트롤러 기록의 reason에 있습니다.", [])

# 코드 → (무슨 일인가, 추가로 볼 묶음)
REASONS = {
    # 복구 진행 중 멈춤
    "stage_timeout": ("복구의 한 단계가 제한 시간 안에 끝나지 않았습니다. 옛 실행이 안 멈췄거나 새 JobSet 제출이 확인되지 않은 경우입니다. 어느 단계인지는 컨트롤러 기록의 stage에 있습니다.", ["pods", "fencing"]),
    "api_attempts_exhausted": ("복구 중 쿠버네티스 · AWS API 호출이 재시도 한도까지 실패했습니다. 어떤 호출인지는 컨트롤러 기록의 operation_error에 있습니다.", ["pods"]),
    "operation_error": ("복구 작업을 실행하다 오류가 났습니다. 오류 종류 · HTTP 상태 · 호출 경로는 컨트롤러 기록의 operation_error에 있습니다.", []),
    "restore_or_training_failed": ("새 세대가 체크포인트 복원이나 첫 학습 step에서 실패했습니다. 재시작해도 같은 실패가 날 수 있어 멈췄습니다.", ["init", "trainer"]),
    "checkpoint_corrupt": ("복원에 쓰려던 체크포인트가 손상으로 격리됐습니다. 이전 체크포인트로 이어 갈지 사람이 정해야 합니다.", ["init"]),
    "checkpoint_identity_missing": ("체크포인트 문제 보고에 세대 · step 정보가 없어 어느 체크포인트인지 알 수 없습니다.", ["init"]),
    "restore_baseline_mismatch": ("문제가 보고된 체크포인트가 검증된 복원 기준과 다릅니다.", ["init"]),
    "retry_limit_reached": ("이 작업의 자동 복구가 연속 한도(3회)에 닿아 시도 횟수를 다 썼습니다. 직전 복구 사건들의 원인과 실행 상태를 확인해 주세요.", ["holds", "trainer", "pods"]),
    # 초기화(ckpt-init) 실패
    "init_non_transient_failure": ("체크포인트 내려받기(ckpt-init)가 재시도로 풀리지 않는 오류(S3 403 · 인증 · 대상 없음 등)로 실패했습니다. 권한 · 설정을 고친 뒤 재검토해야 이어집니다.", ["init", "pods"]),
    "config_mismatch": ("학습 초기화 설정이 등록된 값과 달라 시작할 수 없습니다(종료 코드 5). 작업 설정을 고쳐야 합니다.", ["init"]),
    "registration_missing": ("작업의 펜싱 등록 정보가 없습니다. 컨트롤러가 대신 만들지 않으므로 제출 경로를 확인합니다.", ["fencing", "init"]),
    "init_identity_missing": ("초기화 실패 보고에 Pod · JobSet UID가 없어 어느 실행인지 확인할 수 없습니다.", ["init", "pods"]),
    "init_detail_invalid": ("초기화 실패 보고의 세부 값 형식이 잘못돼 재시도해도 되는 오류인지 판단할 수 없습니다.", ["init"]),
    "init_jobset_unverified": ("초기화 실패가 지금 세대의 JobSet에서 난 것인지 확인되지 않았습니다. 배치 정보가 등록되면 다시 대조합니다.", ["init", "pods"]),
    "generation_mismatch": ("초기화 때 본 세대가 펜싱 기록의 세대와 다릅니다. 옛 세대 Pod가 늦게 뜬 경우일 수 있습니다.", ["fencing", "pods"]),
    "owner_conflict": ("초기화 때 실행 소유권을 얻지 못했습니다. 같은 작업의 다른 실행이 소유권을 쥐고 있을 수 있습니다.", ["fencing", "pods"]),
    # 분류 · 사건 식별
    "classifier_hold": ("장애 분류기가 이 사건을 hold로 냈습니다(원인을 가리지 못함 · 수집 이상 · 증거 부족 등). 분류기가 왜 그렇게 봤는지는 판정 로그에 있습니다.", ["classifier", "trainer"]),
    "unclassified_job_failure": ("작업이 실패로 끝났는데 300초 안에 분류기 사건이 오지 않았습니다. 원인을 모르는 채 재시작하지 않으려고 멈췄습니다.", ["classifier", "trainer", "pods"]),
    "ambiguous_job_failure": ("작업 실패와 연결할 수 있는 장애 사건이 여러 건이라 어느 것인지 특정하지 못했습니다.", ["classifier", "trainer"]),
    "job_identity_unresolved": ("사건에 작업 ID나 세대가 없어 어느 작업의 장애인지 알 수 없습니다. 빈 노드에서 난 장애면 이 사유가 정상입니다.", ["classifier"]),
    "node_identity_unresolved": ("사건의 노드를 확인할 수 없어 격리 · 이전 대상을 정하지 못했습니다.", ["classifier", "pods"]),
    "unknown_cluster": ("사건의 클러스터가 컨트롤러 설정에 등록돼 있지 않습니다. EKS를 다시 만들었거나 이름이 바뀐 경우입니다.", ["classifier"]),
    "collector_unhealthy": ("분류기가 그 클러스터의 수집 상태를 비정상으로 표시했습니다. 지표를 믿을 수 없어 조치하지 않았습니다.", ["collector", "site"]),
    "watchdog_missing_and_no_gpu_fault": ("모니터링의 감시 신호(Watchdog)도 장애 사건도 오지 않습니다. 분류기나 Kafka 경로가 끊겼을 수 있습니다.", ["classifier", "collector"]),
    # 사이트 · VPN
    "vpn_management_path_down": ("VPN 터널이 전부 내려가 관리 경로가 끊겼습니다(EKS 인스턴스는 정상). 정상화가 확인되면 자동으로 이어 갑니다.", ["site", "fencing"]),
    "vpn_execution_identity_missing": ("VPN 단절 사건이 왔지만 멈출 실행의 작업 · 세대 · 배치 UID가 확인되지 않아 중단 대상을 추측하지 않았습니다.", ["site", "fencing"]),
    "site_heartbeat_alive": ("사이트 장애 사건이 왔지만 학습의 하트비트가 계속 들어옵니다. EKS가 아니라 VPN · 관리 경로 문제일 수 있어 대피하지 않았습니다.", ["site", "fencing"]),
    "site_heartbeat_unknown": ("사이트 장애 사건이 왔지만 하트비트를 읽지 못했거나 값이 이상합니다. 살았는지 죽었는지 단정하지 않고 멈췄습니다.", ["site", "fencing"]),
    # 권한 · 잠금 · 세대
    "authority_changed": ("복구 도중 이 작업의 복구 권한(펜싱 기록의 복구 ID)이 다른 복구로 바뀌었습니다.", ["fencing", "holds"]),
    "recovery_lock_unresolved": ("같은 작업을 다른 복구가 잡고 있는데, 이 사건이 그 복구와 같은 장애인지 확인되지 않았습니다.", ["fencing", "holds"]),
    "existing_recovery_linked": ("이미 진행 중인 복구와 같은 학습 그룹의 사건이라 그 복구에 연결됐습니다.", ["holds"]),
    "execution_generation_superseded": ("사건의 세대가 지금 세대보다 낮습니다. 이미 새 세대로 넘어간 뒤에 온 늦은 사건입니다.", ["fencing"]),
    "unexpected_fencing_phase": ("펜싱 기록의 단계가 이 복구가 기대한 단계와 다릅니다.", ["fencing"]),
    "invalid_stop_deadline": ("옛 실행의 종료 대기 마감 시각이 없거나 잘못됐습니다.", ["fencing"]),
    "observe_mode_cancel": ("컨트롤러가 관찰 모드로 바뀌어 진행 중이던 복구를 멈췄습니다. 설정(mode)을 확인합니다.", []),
    # 재배치 · 배치
    "invalid_relocation_owner": ("새 실행이 뜬 자리가 요청한 재배치 조치와 맞지 않습니다(예: 예비 노드로 가야 하는데 다른 노드).", ["pods", "fencing"]),
    "relocation_action_unresolved": ("이미 있는 재배치 요청의 조치를 확인할 수 없습니다.", ["relocation", "pods"]),
    "original_jobset_missing": ("제출 원본 JobSet의 주소나 해시가 등록돼 있지 않아 새 세대를 만들 수 없습니다.", ["fencing"]),
    "original_jobset_invalid": ("제출 원본 JobSet이 크기 · 해시 검증에 실패했거나 JobSet이 아닙니다.", ["fencing"]),
    "old_placement_incomplete": ("이전 세대의 배치 정보(어느 노드에 있었는지)가 부족해 재배치를 정할 수 없습니다.", ["pods"]),
    "old_placement_pending": ("이전 세대의 배치 정보가 아직 등록되지 않았습니다. 들어오면 같은 사건으로 이어 갑니다.", ["pods"]),
    "old_placement_mismatch": ("장애가 난 노드가 이전 세대가 돌던 노드와 다릅니다. 다른 작업의 장애이거나 배치 기록이 어긋난 경우입니다.", ["pods", "classifier"]),
    # 스트래글러
    "straggler_identity_unresolved": ("느린 노드나 작업을 확인할 수 없습니다.", ["straggler", "classifier"]),
    "straggler_auto_migration_disabled": ("느린 노드 자동 이전이 컨트롤러 설정에서 꺼져 있습니다. 학습은 그대로 돕니다.", ["straggler"]),
    "straggler_migration_limit": ("이 작업의 느린 노드 자동 이전 횟수가 한도(작업당 1회)에 닿았습니다. 학습은 그대로 돕니다.", ["straggler", "holds"]),
    "straggler_evidence_incomplete": ("느려진 정도를 판단할 자료(지속 시간 · 원인 노드 · 예상 이득)가 부족합니다.", ["straggler", "classifier"]),
    "straggler_capacity_unknown": ("옮길 자리(GPU 수)를 확인하지 못했습니다. 학습은 그대로 돕니다.", ["straggler", "pods"]),
    "straggler_capacity_insufficient": ("옮길 예비 GPU가 모자랍니다. 학습은 그대로 돌고, 다음 스트래글러 사건 때 다시 봅니다.", ["straggler", "pods"]),
    "other": _UNKNOWN,
}


def explain(reason):
    """사유 코드의 한글 설명. 표에 없으면 공통 문구."""
    return REASONS.get(reason, _UNKNOWN)[0]


def commands(reason, values):
    """(이름, 어디서, 채운 명령) 목록. 값이 없는 빈칸이 든 명령은 뺀다."""
    templates = list(COMMON)
    for group in REASONS.get(reason, _UNKNOWN)[1]:
        templates += CHECKS[group]
    filled = []
    present = {k: v for k, v in values.items() if v}
    for name, where, template in templates:
        try:
            filled.append((name, Template(where).substitute(present), Template(template).substitute(present)))
        except KeyError:
            continue
    return filled
