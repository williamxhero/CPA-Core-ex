# fork-requirement: CORE-16
import contextlib
import io
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).with_name("typesafe_triage.py")
REPO = "example/fixture"


class TypeSafeTriageTests(unittest.TestCase):
    def test_pr_and_issue_triage_use_rules_and_apply_labels(self):
        cases = (
            (["pr", "42"], "pr", ["view", "42"], {"number": 42, "title": "Core fix"},
             {"score": {"score": 2.5}, "action": {"choice": "merge_priority"}}, "priority-merge"),
            (["issue-batch", "--min-batch", "1"], "issue", ["list"], [{"number": 42, "title": "Typo"}],
             {"score_42": {"score": 0}}, "invalid"),
        )
        for args, kind, read_args, response, answers, label in cases:
            with self.subTest(mode=args[0]):
                def github(argv, **kwargs):
                    self.assertEqual(argv[0], "gh")
                    self.assertIn(REPO, argv)
                    data = response if argv[1:2 + len(read_args)] == [kind, *read_args] else None
                    return subprocess.CompletedProcess(argv, 0, json.dumps(data), "")

                with (patch.dict(os.environ, {"GITHUB_REPOSITORY": REPO, "TYPESAFE_API_KEY": "fixture"}, clear=True),
                      patch.object(sys, "argv", [str(SCRIPT), *args]),
                      patch("subprocess.run", side_effect=github) as gh,
                      patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps({"answers": answers}).encode())) as jev,
                      contextlib.redirect_stdout(io.StringIO())):
                    runpy.run_path(str(SCRIPT), run_name="__main__")

                jev.assert_called_once()
                request = jev.call_args.args[0]
                payload = json.loads(request.data)
                rules = payload["state"]["user_rules"]
                self.assertEqual(rules["rules"]["high_priority_threshold"], 2.5)
                self.assertTrue(rules["ignore_patterns"])
                self.assertIn(["gh", kind, "edit", "42", "--repo", REPO, "--add-label", label],
                              [call.args[0] for call in gh.call_args_list])

    def test_without_api_key_exits_before_network_or_github(self):
        output = io.StringIO()
        with (patch.dict(os.environ, clear=True), patch.object(sys, "argv", [str(SCRIPT), "pr", "42"]),
              patch("subprocess.run") as gh, patch("urllib.request.urlopen") as jev,
              contextlib.redirect_stdout(output), self.assertRaises(SystemExit) as result):
            runpy.run_path(str(SCRIPT), run_name="__main__")
        self.assertEqual(result.exception.code, 0)
        self.assertIn("TYPESAFE_API_KEY is not set", output.getvalue())
        gh.assert_not_called()
        jev.assert_not_called()


if __name__ == "__main__":
    unittest.main()
