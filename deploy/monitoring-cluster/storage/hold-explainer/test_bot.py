"""hold-explainer 단위 테스트. 실행: python -m unittest discover -s deploy/monitoring-cluster/storage/hold-explainer"""
import json
import re
import tempfile
import threading
import time
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import bot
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
        values = {"job_id": "bcbe3961", "event_id": "b14ec4743019bef284aa9af4436124af"}
        for code in reasons.REASONS:
            for name, where, command in reasons.commands(code, values):
                self.assertNotIn("$", where + command, f"{code}: {name}")

    def test_commands_needing_a_missing_value_are_dropped(self):
        got = reasons.commands("classifier_hold", {"job_id": "bcbe3961", "event_id": None})
        self.assertTrue(got)
        for _, _, command in got:
            self.assertNotIn("event", command)

    def test_unknown_reason_gets_common_text_and_commands(self):
        self.assertEqual(reasons.explain("brand_new_code"), reasons.explain("other"))
        self.assertEqual(len(reasons.commands("brand_new_code", {"job_id": "j", "event_id": "e"})), len(reasons.COMMON))


SUMMARY = "작업 bcbe3961 · 미등록 사유 (vpn_management_path_down) — 운영자 확인 필요"
EVENT = "b14ec4743019bef284aa9af4436124af"


def alert(alertname="RecoveryHold", reason="vpn_management_path_down", starts="2026-12-16T01:00:00Z"):
    return {"status": "firing", "startsAt": starts,
            "labels": {"alertname": alertname, "cluster": "onprem-manager", "job_id": "bcbe3961", "reason": reason},
            "annotations": {"summary": SUMMARY}}


class Fake(BaseHTTPRequestHandler):
    """가짜 Loki + Slack. 서버 객체의 loki_ok · history · posts를 읽고 쓴다."""

    def _send(self, code, body):
        self.send_response(code)
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        if self.path.startswith("/loki/"):
            if not self.server.loki_ok:
                return self._send(500, {})
            query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)["query"][0]
            self.server.loki_queries.append(query)
            lines = [  # 옛 사건 · 다른 사유 · 최신 사건 순서를 섞어 둔다
                ["1797323406104438434", json.dumps({"component": "recovery-transition", "event_id": "old", "job_id": "bcbe3961", "state": "HOLD", "reason_code": "vpn_management_path_down"})],
                ["1797325001360893327", json.dumps({"component": "recovery-transition", "event_id": EVENT, "job_id": "bcbe3961", "state": "HOLD", "reason_code": "vpn_management_path_down"})],
                ["1797325009999999999", json.dumps({"component": "recovery-transition", "event_id": "other", "job_id": "bcbe3961", "state": "HOLD", "reason_code": "stage_timeout"})],
                ["1797325010000000000", "not json"],
            ]
            return self._send(200, {"data": {"result": [{"stream": {}, "values": lines}]}})
        self.server.auth.append(self.headers.get("Authorization"))
        self._send(200, {"ok": True, "messages": self.server.history})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.posts.append(body)
        self._send(200, {"ok": True})

    def log_message(self, *args):
        pass


class BotTest(unittest.TestCase):
    def setUp(self):
        self.server = HTTPServer(("127.0.0.1", 0), Fake)
        self.server.loki_ok, self.server.loki_queries, self.server.auth = True, [], []
        self.server.history = [{"ts": "111.222", "text": "", "attachments": [{"text": "• " + SUMMARY + "\n"}]},
                               {"ts": "100.000", "text": "다른 알림"}]
        self.server.posts = []
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.token = tempfile.NamedTemporaryFile("w", suffix=".token")
        self.token.write("xoxb-test\n")
        self.token.flush()
        url = "http://127.0.0.1:%d" % self.server.server_port
        self.bot = bot.Bot(url, url, self.token.name, "C123", tries=2, interval=0)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.token.close()

    def test_replies_in_thread_with_event_id_and_commands(self):
        self.bot.handle(alert())
        (post,) = self.server.posts
        self.assertEqual((post["channel"], post["thread_ts"]), ("C123", "111.222"))
        self.assertIn("VPN 터널이 전부 내려가", post["text"])
        self.assertIn("event#" + EVENT, post["text"])  # 같은 사유의 가장 최근 사건
        self.assertIn("inspect_holds.py --job-id bcbe3961", post["text"])
        self.assertNotIn("$", post["text"])
        self.assertNotIn(SUMMARY, post["text"])  # 스레드 안에서는 원글 문구를 되풀이하지 않는다
        self.assertEqual(self.server.auth[0], "Bearer xoxb-test")
        self.assertIn('|= "bcbe3961"', self.server.loki_queries[0])

    def test_posts_top_level_with_summary_when_parent_is_missing(self):
        self.server.history = [{"ts": "100.000", "text": "다른 알림"}]
        self.bot.handle(alert())
        (post,) = self.server.posts
        self.assertNotIn("thread_ts", post)
        self.assertIn(SUMMARY, post["text"])
        self.assertEqual(len(self.server.auth), 2)  # tries만큼 찾아봤다

    def test_loki_failure_still_replies_without_event_id(self):
        self.server.loki_ok = False
        self.bot.handle(alert())
        (post,) = self.server.posts
        self.assertEqual(post["thread_ts"], "111.222")
        self.assertNotIn("event#", post["text"])
        self.assertIn("inspect_holds.py --job-id bcbe3961", post["text"])

    def test_same_alert_is_answered_once(self):
        self.bot.handle(alert())
        self.bot.handle(alert())
        self.bot.handle(alert(starts="2026-12-16T02:00:00Z"))  # 새로 울린 것은 다시 단다
        self.assertEqual(len(self.server.posts), 2)

    def test_missing_token_does_not_raise(self):
        self.bot.token_file = "/nonexistent/token"
        self.bot.handle(alert())
        self.assertEqual(self.server.posts, [])

    def test_only_firing_recovery_hold_is_wanted(self):
        self.assertTrue(bot.wanted(alert()))
        self.assertFalse(bot.wanted(alert(alertname="RecoveryRejected")))
        self.assertFalse(bot.wanted(dict(alert(), status="resolved")))

    def test_global_hold_without_job_id_skips_loki(self):
        a = alert()
        a["labels"]["job_id"] = ""
        self.bot.handle(a)
        self.assertEqual(self.server.loki_queries, [])
        self.assertEqual(len(self.server.posts), 1)

    def test_unsafe_label_values_never_reach_commands_or_loki(self):
        a = alert()
        a["labels"]["job_id"] = 'x"; rm -rf ~ #'
        a["labels"]["reason"] = "`curl evil`"
        self.bot.handle(a)
        (post,) = self.server.posts
        self.assertNotIn("rm -rf", post["text"])
        self.assertNotIn("curl evil", post["text"])
        self.assertIn("사유 `other`", post["text"])
        self.assertEqual(self.server.loki_queries, [])

    def test_leading_hyphen_job_id_is_dropped(self):
        a = alert()
        a["labels"]["job_id"] = "--all-namespaces"
        self.bot.handle(a)
        self.assertNotIn("--all-namespaces", self.server.posts[0]["text"])

    def test_two_unsafe_alerts_are_not_merged(self):
        a, b = alert(), alert()
        a["labels"]["job_id"], b["labels"]["job_id"] = "bad one", "bad two"
        self.bot.handle(a)
        self.bot.handle(b)
        self.assertEqual(len(self.server.posts), 2)

    def test_non_string_label_values_do_not_raise(self):
        a = alert()
        a["labels"]["job_id"] = ["list"]
        self.bot.handle(a)
        self.assertEqual(len(self.server.posts), 1)

    def test_bad_annotations_do_not_block_the_real_alert(self):
        bad = alert()
        bad["annotations"] = ["not a dict"]
        self.bot.handle(bad)   # 문구가 없어 원글을 못 찾고 일반 메시지로 나간다
        self.assertEqual(len(self.server.posts), 1)
        self.assertNotIn("thread_ts", self.server.posts[0])


if __name__ == "__main__":
    unittest.main()
