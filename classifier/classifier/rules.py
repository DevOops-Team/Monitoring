"""표 판정 (docs/classifier.md 3절). 신호 1건 → category · suggested_action · confidence."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from .model import CAUSES, KILLED, NETWORK
from .signals import Signal

RULES_PATH = Path(__file__).with_name("rules.yaml")
# 「학습이 끝났다」는 결과 신호. 원인 사건(Xid · 노드 소실 · 사이트)에 묶이고(pipeline.py), 메모리 부족 판정은 이 둘에만 있다
EXIT_SIGNALS = ("pod_exit", "job_failed")
SITE_SIGNALS = ("site", "site_recovered")       # 클러스터 단위 신호. 노드가 없고 dedup_key 대상이 cluster/작업이다


@dataclass(frozen=True)
class Verdict:
    category: str
    action: str
    confidence: float
    matched: bool = True        # False = 표에 없어 unmatched()가 정함


def _verdict(row: dict[str, Any], matched: bool = True) -> Verdict:
    return Verdict(row["category"], row["action"], float(row["confidence"]), matched)


class Rules:
    def __init__(self, table: dict[str, Any]):
        self.table = table

    @classmethod
    def load(cls, path: Path = RULES_PATH) -> "Rules":
        return cls(yaml.safe_load(path.read_text(encoding="utf-8")))

    def ignored(self, s: Signal) -> bool:
        ignore = self.table["ignore"]
        return s.xid in ignore["xid"] or s.exit_code in ignore["exit_code"] or s.reason in ignore["reason"]

    def judge(self, s: Signal, collector_healthy: bool, oom: bool = False, worth: bool = True,
              evicted: str | None = None, rebalanced: bool = False, code_error: bool = False,
              site_cause: str | None = None, node_oom: bool = False) -> Verdict | None:
        """None = 이벤트를 만들지 않는다. oom = 신호 밖(trainer 로그)에서 메모리 부족을 확인했다.
        code_error = trainer 로그의 예외 줄로 학습 코드 문제를 확인했다. enrich.py가 찾는다.
        worth = 스트래글러를 옮길 만하다(straggler_evidence). 아니면 category는 두고 hold.
        evicted = 그 작업의 Pod가 쫓겨났다("pod" = 그 Pod의 한도 초과, "node" = 노드 압박). enrich.py가 찾는다.
        rebalanced = 그 작업의 노드를 노드그룹이 재조정 권고로 비우는 중이었다. enrich.py가 찾는다.
        site_cause = 사이트 신호의 원인(site_evidence()가 정한 값). 없으면(꺼져 있으면) 지금까지의 사이트 판정.
        node_oom = 그 Pod가 한도가 아니라 노드 전체 메모리 부족으로 죽었다. 종료 사유(OOMKilled)보다 먼저 본다. enrich.py가 찾는다."""
        if self.ignored(s):
            return None
        v = self._match(s, oom, evicted, rebalanced, code_error, site_cause, node_oom) or self.unmatched(s)
        if s.signal == "straggler" and not worth:
            v = replace(v, action="hold")
        if not collector_healthy and s.signal not in SITE_SIGNALS:    # 사이트 신호는 수집 경로가 죽는 것이 당연하다
            v = self.hold(v)
        return v

    def modelled(self, v: Verdict, category: str, confidence: float, clue: str) -> Verdict | None:
        """모델의 답(category · 확신)과 줄 밖의 단서(clue)로 바꾼 판정. None = 바꾸지 않는다(표대로 낸다).
        표가 「원인 모름 → 재시작」으로 낸 것만 바꾼다. 메모리 부족 · 코드 오류처럼 표가 원인을 정한 것은 그대로다.
        모르거나 엇갈리면 보류가 아니라 표대로(재시작) 낸다 — 사용자 결정 12/07 (docs/classifier.md 5.4절)."""
        t = self.table["model"]
        if not v.matched or (v.category, v.action) != (t["replaces"]["category"], t["replaces"]["action"]):
            return None
        if clue == NETWORK and category not in CAUSES - {NETWORK}:      # 단서가 통신이고 모델은 통신이거나 모른다
            row = t["verdicts"][NETWORK]
            return Verdict(row["category"], row["action"], confidence if category == NETWORK else float(row["confidence"]))
        if clue in (KILLED, NETWORK) or category not in CAUSES:         # 엇갈리거나(누가 죽였다 · 통신) 모델이 모른다
            return None
        row = t["verdicts"][category]
        return Verdict(row["category"], row["action"], confidence)

    def hold(self, v: Verdict) -> Verdict:
        """확인할 수 없는 상태의 판정. category는 두고 hold로 낮춘다."""
        down = self.table["collector_down"]
        return replace(v, action=down["action"], confidence=float(down["confidence"]))

    def _match(self, s: Signal, oom: bool = False, evicted: str | None = None,
               rebalanced: bool = False, code_error: bool = False, site_cause: str | None = None,
               node_oom: bool = False) -> Verdict | None:
        if s.signal == "site" and site_cause in self.table["site_cause"]["verdicts"]:
            return _verdict(self.table["site_cause"]["verdicts"][site_cause])
        if s.signal == "xid":
            for row in self.table["xid"]:
                if s.xid in row["xids"]:
                    return _verdict(row)
            return None
        if s.signal in EXIT_SIGNALS and node_oom:
            return _verdict(self.table["oom_node"])
        if s.signal in EXIT_SIGNALS and (oom or s.reason == "OOMKilled"):
            return _verdict(self.table["oom"])
        if s.signal in EXIT_SIGNALS and code_error:
            return _verdict(self.table["code_error"])
        if s.signal in EXIT_SIGNALS and evicted:
            return _verdict(self.table["evicted_node" if evicted == "node" else "evicted"])
        if s.signal in EXIT_SIGNALS and rebalanced:
            return _verdict(self.table["node_rebalanced"])
        return _verdict(self.table["signal"][s.signal])

    def straggler_evidence(self, node: str, duration: int, remaining_steps: int | None,
                           step_seconds: tuple[float, float] | None) -> tuple[dict[str, Any] | None, bool]:
        """(사건에 넣을 straggler_evidence, 옮길 만한가). step_seconds = (느린, 정상) 평균 step 시간.
        남은 스텝이나 step 시간을 모르면 이득을 계산할 수 없다 → 증거 없이 (None, False)."""
        if remaining_steps is None or step_seconds is None:
            return None, False
        t = self.table["straggler"]
        slow, normal = step_seconds
        loss = remaining_steps * (slow - normal)        # 그대로 둘 때 손해(초)
        cost = t["migration_cost_seconds"]
        evidence = {"duration_seconds": duration, "cause_node": node, "estimated_gain_seconds": round(loss - cost)}
        return evidence, duration >= t["min_duration_seconds"] and loss >= t["safety_factor"] * cost

    def site_evidence(self, r: dict[str, Any]) -> dict[str, Any]:
        """사이트 신호의 근거(enrich.py가 읽은 값) → 사건에 넣을 site_evidence. 원인(cause)을 여기서 정한다.
        r = observed_at(읽은 시각) · vpn_tunnels_up · vpn_tunnels_total · instances_running · instances_impaired ·
        aws_observed_at(AWS 조회에 마지막으로 성공한 epoch 초). 못 읽은 값은 None.
        값이 하나라도 없거나 낡았으면 원인을 정하지 않는다(undetermined → hold)."""
        up, total, running, impaired, aws_at = (r[k] for k in (
            "vpn_tunnels_up", "vpn_tunnels_total", "instances_running", "instances_impaired", "aws_observed_at"))
        fresh = aws_at is not None and r["observed_at"].timestamp() - aws_at <= self.table["site_cause"]["max_evidence_age_seconds"]
        cause = "undetermined"
        if fresh and None not in (up, total, running, impaired):
            healthy = running - impaired
            if total >= 1 and up == 0 and healthy >= 1:
                cause = "management_path"
            elif up >= 1 and healthy == 0:
                cause = "eks"

        def iso(t: datetime) -> str:
            return t.replace(microsecond=0).isoformat().replace("+00:00", "Z")
        return {"state": "down", "cause": cause, "observed_at": iso(r["observed_at"]),
                "vpn_tunnels_up": up, "vpn_tunnels_total": total, "instances_running": running, "instances_impaired": impaired,
                "aws_observed_at": None if aws_at is None else iso(datetime.fromtimestamp(aws_at, timezone.utc))}

    def site_back(self, r: dict[str, Any]) -> bool | None:
        """VPN 상태 재확인(recheck.py): 지금 읽은 근거로 보아 그 사이트가 돌아왔는가. 근거가 없거나 낡았으면 None(판단 못 함).
        돌아옴 = 터널 1개 이상 UP이고 정상 인스턴스가 1개 이상. 지표가 다시 들어오는지는 따로 본다(enrich.py site_now)."""
        up, running, impaired, aws_at = (r[k] for k in (
            "vpn_tunnels_up", "instances_running", "instances_impaired", "aws_observed_at"))
        if aws_at is None or None in (up, running, impaired) or (
                r["observed_at"].timestamp() - aws_at > self.table["site_cause"]["max_evidence_age_seconds"]):
            return None
        return up >= 1 and running - impaired >= 1

    def unmatched(self, s: Signal) -> Verdict:
        """표에 없는 신호가 모이는 자리. 모델을 붙일 때 이 함수만 바꾼다 (docs/classifier.md 5절)."""
        return _verdict(self.table["unmatched"], matched=False)
