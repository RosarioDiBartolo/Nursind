"""Independent printed days are a check on links, never a request to shift observations."""
from contextlib import nullcontext
from copy import deepcopy
from unittest import TestCase
from unittest.mock import Mock, patch

from core.pipeline.fingerprints import fingerprint
from core.workspace.medium_compare.comparison import _locations
from core.workspace.medium_compare.occurrences import diagnose_occurrences


def layout(start=1, end=24):
    words = [dict(word_index=i, x0=4, x1=7, y0=2*i-.5, y1=2*i+.5, text=str(i))
             for i in range(start, end+1)]
    return dict(width=100, height=100, words=words)


def sample(day=10, row=10, direction="E"):
    clock = "08:51"
    value = f"2025-01-{day:02d}", "E", "06:51"
    obs = dict(id=1, time=value[2], direction=value[1], date=value[0],
               bbox=[.31, row*.02-.006, .36, row*.02+.006])
    active = dict(value=value, id="one", origin="ai_integration", inferred=False)
    existing = dict(value=(value[0], "E", clock), id="two", origin="parser", inferred=False)
    old, new = layout(), layout()
    for data, wi in ((old, 41), (new, 65)):
        data["words"].append(dict(word_index=wi, x0=31, x1=36, y0=2*row-.5, y1=2*row+.5,
                                  text=(direction or "")+clock))
    ready = {"one": value, "two": existing["value"]}
    item, = _locations([obs], ready, old, new)[0]
    parsed = dict(period_source="text", year=2025, month=1, events=[existing["value"]])
    page = dict(source_ref=fingerprint("ref"), prior_study=False, historical=parsed, medium=dict(parsed),
                ready=[active, existing], observations=[item], receipt_sha256="receipt")
    src = Mock()
    src.reference.return_value = (dict(prior_study=False), "ref", dict(history_scope="reviewed", review_status="ok"))
    src.db.execute.return_value.fetchone.return_value = None
    src.historical.return_value = (None, old)
    src.receipt.return_value = (new, "receipt")
    src.active.return_value = (ready, [obs])
    return page, src


def report(page):
    header = dict(total=1, status="ok", revision=6122, use="complementary_only")
    pages = {"key": page}
    return dict(header, pages=pages, digest=fingerprint([header, pages]))


def diagnose(page, src, *, expected=None):
    data = report(page)
    with patch("core.workspace.medium_compare.occurrences.snapshot", return_value=nullcontext(src)):
        return diagnose_occurrences(report=data, expected_digest=expected or data["digest"],
                                    workspace=None, medium=None, archive=None)


class OccurrenceTests(TestCase):
    def test_day_not_clock_selects_row(self):
        for day in (8, 9, 10, 11, 12):
            page, src = sample(day)
            saved = deepcopy(page)
            result = diagnose(page, src)
            link, = result["pages"]["key"]
            wanted = "same_day" if day == 10 else "different_day"
            self.assertEqual(result["summary"], {wanted: 1})
            self.assertEqual(link["status"], wanted)
            self.assertEqual([x["day"] for x in link["days"]], [10, 10])
            self.assertEqual(link["word_indices"], [41, 65])
            self.assertEqual(link["existing_ids"], ["two"] if day == 10 else None)
            self.assertEqual(link["candidate_replayed"], [1, 1] if day == 10 else None)
            self.assertTrue(link["both_marked"])
            self.assertEqual(saved, page)
            self.assertEqual(result["use"], "diagnostic_only")

    def test_weak_or_contradictory_evidence_stays_unknown(self):
        for scenario in ("duplicate", "missing", "sparse", "wrong_period", "filename", "offset", "irregular"):
            page, src = sample()
            words = src.receipt.return_value[0]["words"]
            if scenario == "duplicate":
                words.append(dict(words[9], word_index=81))
            if scenario == "missing":
                del words[9]
            if scenario == "sparse":
                words[:] = words[7:12] + words[-1:]
            if scenario == "irregular":
                for i, word in enumerate(words[:-1]):
                    word["text"] = str(1 + i*13 % 31)
            if scenario == "wrong_period":
                page["medium"]["year"] = 2024
            if scenario == "filename":
                page["medium"]["period_source"] = "filename"
            if scenario == "offset":
                for word in words[:-1]:
                    word["y0"] -= 2
                    word["y1"] -= 2
            self.assertEqual(diagnose(page, src)["summary"], {"unbound_day": 1}, scenario)

    def test_explicit_movement_date_requires_two_coincident_dates(self):
        page, src = sample()
        for parsed in (page["historical"], page["medium"]):
            parsed.update(period_source="movement_dates", year=None, month=None)
        for layout_ in (src.historical.return_value[1], src.receipt.return_value[0]):
            for i, word in enumerate(layout_["words"][:-1], 1):
                word["text"] = f"{i:02d}/01/2025"
        self.assertEqual(diagnose(page, src)["summary"], {"same_day": 1})
        day = src.receipt.return_value[0]["words"][9]
        for altered in ("10/01/2024", "10/01/25", "31/02/2025"):
            day["text"] = altered
            self.assertEqual(diagnose(page, src)["summary"], {"unbound_day": 1})
        day.update(text="10/01/2025", y0=22.5, y1=23.5)
        self.assertEqual(diagnose(page, src)["summary"], {"unbound_day": 1})

    def test_no_assumption_on_direction_or_omitted_links(self):
        for marker in (None, "U"):
            page, src = sample(direction=marker)
            self.assertFalse(diagnose(page, src)["pages"]["key"][0]["both_marked"])
        for attr, value in [("event_id", None), ("historical", None)]:
            page, src = sample()
            page["observations"][0][attr] = value
            self.assertFalse(diagnose(page, src)["pages"])
            src.historical.assert_not_called()

    def test_explicit_marker_requires_the_immediate_left_prefix(self):
        page, src = sample(direction=None)
        for layout_ in (src.historical.return_value[1], src.receipt.return_value[0]):
            layout_["words"][-1]["line_id"] = "day"
            layout_["words"].append(dict(word_index=180, x0=29, x1=30, y0=19.5, y1=20.5,
                                         line_id="day", text="E"))
        row, = diagnose(page, src)["pages"]["key"]
        self.assertTrue(row["both_marked"])
        self.assertEqual(row["markers"][0]["kind"], "prefix")
        layout_["words"][-1]["line_id"] = "other"
        self.assertFalse(diagnose(page, src)["pages"]["key"][0]["both_marked"])

    def test_row_label_distinct_from_prefix(self):
        page, src = sample(direction=None)
        for parsed in (page["historical"], page["medium"]):
            parsed.update(period_source="movement_dates", year=None, month=None)
        for layout_ in (src.historical.return_value[1], src.receipt.return_value[0]):
            layout_["words"][-1]["line_id"] = "row"
            for i, word in enumerate(layout_["words"][:-1], 1):
                word["text"] = f"{i:02d}/01/2025"
            layout_["words"].append(dict(word_index=180, x0=41, x1=46, y0=19.5, y1=20.5,
                                         line_id="row", text="ENTRATA"))
        row, = diagnose(page, src)["pages"]["key"]
        self.assertTrue(row["both_marked"])
        self.assertEqual(row["markers"][1]["kind"], "row_label")
        layout_["words"].append(dict(word_index=182, x0=48, x1=52, y0=19.5, y1=20.5,
                                     line_id="row", text="USCITA"))
        self.assertFalse(diagnose(page, src)["pages"]["key"][0]["both_marked"])

    def test_protected_previous_or_manual_never_read(self):
        page, src = sample()
        src.db.execute.return_value.fetchone.return_value = (1,)
        self.assertEqual(diagnose(page, src)["summary"], {"held": 1})
        src.historical.assert_not_called()
        src.receipt.assert_not_called()
        page, src = sample()
        page["ready"][1]["origin"] = "manual_integration"
        self.assertFalse(diagnose(page, src)["pages"])
        src.historical.assert_not_called()

    def test_input_change_invalidates_diagnostic(self):
        page, src = sample()
        with self.assertRaisesRegex(ValueError, "comparison_changed"):
            diagnose(page, src, expected="stale")
        src.reference.assert_not_called()
        src.receipt.return_value = (layout(), "changed")
        with self.assertRaisesRegex(ValueError, "evidence_changed"):
            diagnose(page, src)
        page, src = sample()
        src.active.return_value[1][0]["id"] = 9
        with self.assertRaisesRegex(ValueError, "observations_changed"):
            diagnose(page, src)
