// 조회 부하 시험 (GPU-421): Mimir · Loki의 「조회 경로」에만 부하를 건다. 쓰기 경로 · 분류기 웹훅 · Kafka에는 아무것도 보내지 않는다.
// 조회문은 실제로 쓰는 것을 그대로 옮겼다: 분류기 보강 조회(classifier/classifier/enrich.py) · Backend GPU 현황 · loss 곡선
// (Backend internal/repository/gpu.go · loss.go) · Grafana 「GPU」 대시보드.
//
// 실행(맥, 이미지는 출시 2주가 넘은 버전으로 고정):
//   docker run --rm -i -e STAGES=5,20,50 -e AT=<unix초> -e JOB=<작업 ID> -e GEN=<세대> grafana/k6:2.4.0 run - < scripts/k6-query-load.js
// 환경 변수:
//   STAGES  동시 사용자 수를 단계별로(쉼표). 단계마다 STAGE_SECONDS(기본 120초) 유지한다
//   AT      조회 기준 시각(unix초). 비우면 지금. EKS가 꺼져 있으면 지금 기준 조회는 빈 답이라 가볍다 → EKS가 켜져 있던 시각을 준다
//   CLUSTER · JOB · GEN  조회문에 넣을 클러스터 · 작업 · 세대
// 오류율이 10%를 넘으면 스스로 멈춘다(조회가 무너지는 지점을 넘겨 운영 알람 평가까지 흔들지 않게).
import http from 'k6/http';
import { check, sleep } from 'k6';

const MIMIR = __ENV.MIMIR || 'http://172.30.0.35:9009/prometheus';
const LOKI = __ENV.LOKI || 'http://172.30.0.35:3100';
const C = __ENV.CLUSTER || 'eks-a';
const JOB = __ENV.JOB || '63ea2c9d';
const GEN = __ENV.GEN || '1';
const AT = Number(__ENV.AT) || Math.floor(Date.now() / 1000);
const HOLD = `${__ENV.STAGE_SECONDS || 120}s`;

export const options = {
  stages: (__ENV.STAGES || '5').split(',').map((n) => ({ duration: HOLD, target: Number(n) }))
    .flatMap((s) => [{ duration: '10s', target: s.target }, s]),
  thresholds: { http_req_failed: [{ threshold: 'rate<0.10', abortOnFail: true, delayAbortEval: '30s' }] },
  summaryTrendStats: ['med', 'p(95)', 'max'],
};

const pods = `job\\\\-${JOB}\\\\-g${GEN.padStart(4, '0')}\\\\-.+`;
const instant = (name, query) => ({ name, url: `${MIMIR}/api/v1/query?query=${encodeURIComponent(query)}&time=${AT}&timeout=3s` });
const range = (name, query, seconds, step) => ({
  name, url: `${MIMIR}/api/v1/query_range?query=${encodeURIComponent(query)}&start=${AT - seconds}&end=${AT}&step=${step}&timeout=5s`,
});
const logs = (name, query) => ({
  name, url: `${LOKI}/loki/api/v1/query_range?query=${encodeURIComponent(query)}&start=${AT - 600}000000000&end=${AT + 60}000000000&limit=1&direction=forward`,
});

const QUERIES = [
  // 분류기 보강 조회 (한 사건에 3번쯤 나간다)
  instant('clf_collector', `up{cluster="${C}", job=~"prometheus-agent|otel-gateway"}`),
  instant('clf_job', `last_over_time(kube_pod_labels{cluster="${C}", label_devoops_job_id!=""}[5m])`),
  instant('clf_pod_uids', `group by (uid) (last_over_time(kube_pod_info{cluster="${C}", namespace="training"}[10m]) and on (namespace, pod)`
    + ` last_over_time(kube_pod_labels{cluster="${C}", namespace="training", label_devoops_job_id="${JOB}", label_devoops_generation="${GEN}"}[10m]))`),
  instant('clf_progress', `max(max_over_time(train_current_step{job_id="${JOB}", generation="${GEN}"}[15m]))`),
  logs('clf_failed_line', `{k8s_cluster_name="${C}", k8s_namespace_name="training", k8s_container_name="trainer", k8s_pod_name=~"${pods}"} |= "failed (exitcode"`),
  logs('clf_kernel_oom', `{k8s_cluster_name="${C}", service_name="kernel"} |= "oom-kill:constraint=CONSTRAINT_MEMCG"`),
  // Backend GPU 현황 화면 · loss 곡선
  instant('be_nodes', `{__name__=~"up|kube_node_info|kube_node_labels|kube_node_status_condition|kube_node_spec_unschedulable|kube_pod_info|kube_pod_status_phase|kube_pod_labels",cluster="${C}"}`
    + ` or {__name__=~"kube_node_status_capacity|kube_node_status_allocatable|kube_pod_container_resource_requests|kube_pod_init_container_resource_requests",resource="nvidia_com_gpu",cluster="${C}"}`),
  instant('be_dcgm', `{__name__=~"DCGM_FI_DEV_(GPU_UTIL|FB_USED|FB_FREE|GPU_TEMP)",cluster="${C}"}`),
  range('be_loss', `max(avg_over_time(train_loss{job_id="${JOB}", generation="${GEN}"}[30s]))`, 3600, 15),
  // Grafana 「GPU」 대시보드 (6시간 창)
  range('graf_gpu_util', 'max by (cluster, node, gpu) (DCGM_FI_DEV_GPU_UTIL{cluster=~"eks-.*"})', 21600, 30),
  range('graf_gpu_temp', 'max by (cluster, node, gpu) (DCGM_FI_DEV_GPU_TEMP{cluster=~"eks-.*"})', 21600, 30),
];

// 조회문별 응답 시간을 요약에 따로 보이게 한다(k6는 임계값이 걸린 태그만 나눠 보여 준다)
for (const q of QUERIES) options.thresholds[`http_req_duration{name:${q.name}}`] = ['max>=0'];

export default function () {
  const q = QUERIES[Math.floor(Math.random() * QUERIES.length)];
  const res = http.get(q.url, { tags: { name: q.name }, timeout: '10s' });
  check(res, { ok: (r) => r.status === 200 }, { name: q.name });
  sleep(0.5);
}
