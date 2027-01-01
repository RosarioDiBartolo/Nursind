"""Synthetic complementary-only compact matches and counterexamples."""
from contextlib import nullcontext
from copy import deepcopy
from time import sleep
import unittest
from unittest.mock import Mock, patch

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.medium_compare import compact
from core.workspace.medium_compare.comparison import _locations


def fixture(a="E0651", b="E06:51", *, header=None, day=10):
    obs = [dict(date="2025-01-10", time="06:51", direction="E", bbox=[.31, .194, .36, .206])]
    ready = {"one": ("2025-01-10", "E", "06:51")}

    def layout(t):
        words = [dict(word_index=i, x0=4, x1=7, y0=2*i-.5, y1=2*i+.5, text=str(i+day-10))
                 for i in range(1, 21)]
        words.append(dict(word_index=30, x0=31, x1=36, y0=19.5, y1=20.5, text=t))
        if header:
            words.append(dict(word_index=31, x0=25, x1=40, y0=0, y1=1, text=header))
        return dict(width=100, height=100, words=words)

    h, m = layout(a), layout(b)
    parsed = dict(period_source="text", year=2025, month=1, events=list(ready.values()))
    page = dict(source_ref=fingerprint("ref"), prior_study=False,
                ready=[dict(id="one", value=ready["one"], origin="ai_integration")],
                historical=parsed, medium=dict(parsed), receipt_sha256="receipt",
                observations=_locations(obs, ready, h, m)[0])
    source = Mock()
    source.reference.return_value = (dict(prior_study=False), "ref",
                                     dict(history_scope="reviewed", review_status="ok"))
    source.db.execute.return_value.fetchone.return_value = None
    source.active.return_value = ready, obs
    source.historical.return_value = None, h
    source.receipt.return_value = m, "receipt"
    return page, source


def check(page, source, *, expected=None):
    header = dict(total=1, status="ok", revision=6122, use="complementary_only")
    pages = {"key": page}
    digest = fingerprint([header, pages])
    report = dict(header, pages=pages, digest=digest)
    saved = deepcopy(report)
    with patch.object(compact, "snapshot", return_value=nullcontext(source)):
        result = compact.diagnose_compact(report=report, expected_digest=expected or digest,
                                          workspace=None, medium=None, archive=None)
    if saved != report:
        raise AssertionError("diagnostic mutated comparison")
    return result


class CompactTests(unittest.TestCase):
    def test_strict_whole_token(self):
        for text in ("E2460", "E2401", "E1260", "U2500", "E650", "E06510", "0651E",
                     "00:000", "X0651", "EW0651", "12 34", "００００", "13.51", "E06:51"):
            self.assertIsNone(compact._token(text))
        self.assertEqual(compact._token(" u2400 "), ("24:00", "U"))
        self.assertEqual(compact._token("0000"), ("00:00", None))

    def test_signed_same_day_and_already_matched(self):
        result = check(*fixture())
        self.assertEqual(result["summary"]["both_signed_dated"], 1)
        self.assertEqual(result["summary"]["additional_positions"], 0)
        self.assertFalse(result["pages"]["key"][0]["medium"]["compact"])
        self.assertEqual(result["use"], "diagnostic_only")
        self.assertEqual(check(*fixture(b="E0651"))["summary"]["additional_positions"], 1)
        self.assertEqual(check(*fixture(a="E06:51"))["pages"]["key"], [])

    def test_never_select_on_clock_or_force_conflicting_marker(self):
        r = check(*fixture("U0700", "U07:00"))
        self.assertEqual(r["summary"]["both_disagree"], 1)
        self.assertEqual(r["summary"]["matching"], 0)
        self.assertFalse(r["pages"]["key"][0]["historical"]["same_direction"])
        for text in ("0651", "U0651"):
            self.assertEqual(check(*fixture(text))["summary"]["both_signed_dated"], 0)
        page, source = fixture()
        h = source.historical.return_value[1]
        h["words"].append(dict(h["words"][-1], text="E0700", word_index=90))
        self.assertEqual(check(page, source)["pages"]["key"], [])

    def test_prior_manual_and_changes(self):
        for blocked in ("prior", "manual", "history"):
            page, source = fixture()
            if blocked == "prior":
                page["prior_study"] = True
            if blocked == "manual":
                page["ready"][0]["origin"] = "manual_integration"
            if blocked == "history":
                source.db.execute.return_value.fetchone.return_value = (1,)
            self.assertEqual(check(page, source)["summary"]["excluded_pages"], 1)
            source.historical.assert_not_called()
        page, source = fixture()
        with self.assertRaisesRegex(ValueError, "compact_comparison_changed"):
            check(page, source, expected="wrong")
        source.reference.assert_not_called()
        source.receipt.return_value = source.receipt.return_value[0], "other"
        with self.assertRaisesRegex(ValueError, "compact_evidence_changed"):
            check(page, source)

    def test_day_and_period_are_mandatory(self):
        self.assertEqual(check(*fixture(day=11))["summary"]["both_signed_dated"], 0)
        for field, value in (("year", 2024), ("month", 12), ("period_source", "filename"),
                             ("period_source", "none"), ("period_source", "ocr_title_calendar")):
            page, source = fixture()
            page["medium"][field] = value
            self.assertEqual(check(page, source)["summary"]["both_signed_dated"], 0)

    def test_other_columns_remain_negative_controls(self):
        for title in ("TOTALI", "TOTC", "TOTALE", "CODICE", "SALDO", "CAUSALI",
                      "GIUSTIFICATIVI", "ASSENZE", "MENSA1", "MENSA2"):
            result = check(*fixture(header=title))
            self.assertEqual(result["summary"]["historical_column_controls"], 1)
            self.assertEqual(result["summary"]["both_signed_dated"], 0)
            self.assertTrue(result["pages"]["key"][0]["historical"]["excluded_column"])

    def test_progress_wait_failure_and_completion(self):
        def short(label, total, interval):
            return progress_operation(label, total=total, interval=.01)
        page, source = fixture()
        with patch.object(compact, "progress_operation", side_effect=short), self.assertLogs(level="INFO") as logs:
            source.historical.side_effect = lambda _: sleep(.08) or source.historical.return_value
            check(page, source)
        self.assertTrue(any("heartbeat" in line and "0/1" in line for line in logs.output))
        self.assertTrue(any("ID=1" in line and "errori=0" in line for line in logs.output))
        source.historical.side_effect = ValueError("simulated_failure")
        with self.assertLogs(level="ERROR"), self.assertRaisesRegex(ValueError, "simulated_failure"):
            check(page, source)
