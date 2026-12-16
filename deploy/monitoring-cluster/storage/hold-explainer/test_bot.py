"""hold-explainer 단위 테스트. 실행: python -m unittest discover -s deploy/monitoring-cluster/storage/hold-explainer"""
import re
import unittest
from pathlib import Path

import reasons

RULES = Path(__file__).resolve().parents[1] / "mimir" / "rules" / "recovery.yml"


def rule_hold_reasons():
    """recovery.yml의 RecoveryHold 문구에 적힌 사유 코드."""
    text = RULES.read_text(encoding="utf-8")
    hold = text.split("- alert: RecoveryHold", 1)[1].split("- alert:", 1)[0]
    return set(re.findall(r'eq \$labels\.reason "([a-z_]+)"', hold))


class ReasonsTest(unittest.TestCase):
    def test_every_rule_reason_is_explained(self):
        found = rule_hold_reasons()
        self.assertGreater(len(found), 30)  # 룰 모양이 바뀌어 0개를 읽는 일을 막는다
        self.assertEqual(found - set(reasons.REASONS), set())

    def test_check_groups_exist(self):
        for code, (_, groups) in reasons.REASONS.items():
            for group in groups:
                self.assertIn(group, reasons.CHECKS, code)

    def test_commands_are_fully_filled(self):
        values = {"job_id": "bcbe3961", "cluster": "eks-a", "event_id": "b14ec4743019bef284aa9af4436124af"}
        for code in reasons.REASONS:
            for name, where, command in reasons.commands(code, values):
                self.assertNotIn("$", where + command, f"{code}: {name}")

    def test_commands_needing_a_missing_value_are_dropped(self):
        got = reasons.commands("classifier_hold", {"job_id": "bcbe3961", "cluster": "eks-a", "event_id": None})
        self.assertTrue(got)
        for _, _, command in got:
            self.assertNotIn("event", command)

    def test_unknown_reason_gets_common_text_and_commands(self):
        self.assertEqual(reasons.explain("brand_new_code"), reasons.explain("other"))
        self.assertEqual(len(reasons.commands("brand_new_code", {"job_id": "j", "event_id": "e"})), len(reasons.COMMON))


if __name__ == "__main__":
    unittest.main()
