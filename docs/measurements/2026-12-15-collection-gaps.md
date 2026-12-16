# EKS 수집 빈 곳을 메운 뒤 실측: 네트워크 플러그인 로그 · 이벤트 · 지표 (2026-12-15, GPU-421)

- 측정: 2026-12-15 18:18 ~ 18:24 KST. `eks-a`(CPU `t3.large` 1 + GPU `g4dn.xlarge` 5 = 6노드, 09:18에 만든 것) · 관리 클러스터
- 운영 버전: Monitoring v1.81.0(PR #490 · #491). 18:13 main 머지 → 18:15 ~ 18:16 ArgoCD 반영(`gpu-eks-monitoring-eks-a` · `gpu-monitoring-agents`)
- 넣은 것 4개: 컨테이너 로그 `read_from_head` · `service_name="aws-cni"` · `service_name="k8s-events"` · job `aws-node` · `coredns`. 설명은 `deploy/README.md`
- 계기: 같은 날 새 세대 Pod 2개의 `ckpt-init`가 첫 요청 전에 52 ~ 60초 멈췄는데 볼 자료가 없었다(`2026-12-15-adr54-xid43-xid79-straggler.md`)

## 1. 반영 전 검증 (kind, 16:47 ~ 16:50)

`deploy/kind/agents`를 kind 1노드에 올림. 데이터는 실제 Loki · Mimir에 `kind-test`로 들어간다.

| 대상 | 방법 | 결과 |
|---|---|---|
| 먼저 찍힌 줄 | Fluent Bit을 올리기 전에 Pod가 3줄을 찍음 | 3줄 모두 Loki에 옴 |
| 네트워크 플러그인 로그 | 노드에 가짜 `ipamd.log` · `plugin.log` | `service_name="aws-cni"`, `k8s_node_name` · `log_file` 붙음 |
| 이벤트 | 시험 Pod 생성 | `service_name="k8s-events"`, 본문 = 메시지, 권한 오류 0건 |
| CoreDNS 지표 | `up{cluster="kind-test",job="coredns"}` | 1, Pod당 196 샘플 |

`aws-node` 지표는 kind에 없어 반영 뒤에만 확인했다.

## 2. 반영 뒤 실측 (18:18 ~ 18:21)

```promql
count by (cluster,job) (up{job=~"aws-node|coredns"} == 1)
sum by (cluster,job) (scrape_samples_scraped{job=~"aws-node|coredns"})
max by (cluster,exporter) (otelcol_exporter_queue_size{cluster="eks-a"})
sum by (cluster) (increase(fluentbit_output_retries_total{cluster="eks-a"}[5m]))
count_over_time(up{cluster="eks-a",job="prometheus-agent"}[10m])
```
```logql
sum by (k8s_cluster_name, service_name) (count_over_time({service_name=~"aws-cni|k8s-events"}[5m]))
sum by (k8s_node_name) (count_over_time({k8s_cluster_name="eks-a", service_name="aws-cni"}[1m]))
sum(bytes_over_time({k8s_cluster_name="eks-a", service_name="aws-cni"}[1m]))
sum(bytes_over_time({k8s_cluster_name="eks-a"}[1m]))
```

| 항목 | 값 |
|---|---|
| `aws-node` 수집 | eks-a 6/6 up(노드 사이 61678이 열려 있음). 샘플 합 795(노드당 약 130) |
| `coredns` 수집 | eks-a 2/2 · 관리 클러스터 2/2 up. 샘플 합 438 · 669 |
| 이벤트 | 5분에 eks-a 47건 · 관리 클러스터 48건 |
| `aws-cni` 평소 양 | 노드당 86줄/분(CPU 노드 97). 합 약 70KB/분 |
| eks-a 전체 로그 | 약 94KB/분 → `aws-cni`가 약 75% |
| 처음 반영 때 밀린 분 | 5분 창에 160,450줄 · 22.3MB(노드별 8,303 ~ 52,517줄). 약 3분 안에 끝남 |
| 전송 | Fluent Bit 재시도 0 · 실패 0, 게이트웨이 큐 0 |
| 지표 공백 | Agent가 다시 뜨면서 10분 창 40개 중 39개 = 샘플 1개 |
| 알람 | `Failover*` firing 0. 관리 클러스터 `MonitoringTargetDown` pending 2개(교체 전 옛 Pod 주소)는 18:24에 사라짐 |

## 3. 결론

- 네 가지 모두 운영에서 들어온다. 시계열 증가는 eks-a 약 1,200 · 관리 클러스터 약 670으로 한도와 무관한 크기다
- `aws-cni`는 DEBUG 수준이라 EKS 로그 바이트의 대부분이 된다. 하루 약 100MB(6노드). 줄여야 하면 Fluent Bit 입력에서 `"level":"debug"` 줄을 거른다 — 지금은 그대로 둔다(조사에 필요한 것이 그 줄이다)
- 돌고 있는 노드에 처음 반영하면 쌓여 있던 파일 전체가 한 번에 올라간다. 이번에는 3분 · 재시도 0으로 지나갔다. 새로 만든 EKS에서는 파일이 작아 해당 없다
- **남은 확인**: 새 EKS 노드에서 Fluent Bit보다 먼저 찍힌 `node-exporter` · `kube-proxy` 첫 줄이 들어오는지(kind에서만 확인). 측정 직후 EKS를 내렸다
- 다루지 않은 것: EKS 제어 영역 로그 · 긴 줄 건너뜀(`skip_long_lines`) 건수 · `aws-eks-nodeagent` 지표
