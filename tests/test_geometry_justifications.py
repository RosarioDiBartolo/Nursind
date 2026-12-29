import pytest

from core.workspace.geometry_justifications import retain_suspicions


def fixture(tokens):
    words = []
    lines = []
    for lid, cells in enumerate([[(0, "Giorno"), (100, "Timbrature"), (300, "Mensa")],
                                 [(0, "Mar"), (8, "02"), *[(40+i*32, t) for i,t in enumerate(tokens)]]]):
        indices = []
        for x, text in cells:
            indices.append(len(words))
            words.append(dict(word_index=len(words), line_id=lid, x0=x, x1=x+12,
                              y0=lid*20, y1=lid*20+10, text=text))
        lines.append(dict(line_id=lid, word_indices=indices))
    page = dict(integration_context=dict(spatial_context=dict(words=words, lines=lines)))
    candidate = dict(line_id=1, word_indices=[5], text=tokens[0],
                     evidence=dict(lane=dict(kind="repeated_explicit_lane")))
    gap = dict(diagnostic_only=True, reason="suspected_unrecognized_punch",
               geometry_evidence=dict(candidate=candidate))
    return page, gap


def test_coded_description_needs_whole_cell_and_bound_candidate():
    page, gap = fixture(["PERM.", "RETR.", "(12345)"])
    assert not retain_suspicions(page, [gap])
    candidate = gap["geometry_evidence"]["candidate"]
    candidate["text"] = "other"
    assert retain_suspicions(page, [gap]) == [gap]
    candidate["text"] = "PERM."
    candidate["evidence"]["lane"]["kind"] = "observed_header"
    assert retain_suspicions(page, [gap]) == [gap]


@pytest.mark.parametrize("extra", [["8,01p"], ["E07:01"], ["730"], ["2010"], ["07", "30"],
                                    ["7:", "20"], ["U"], ["8,OOp"], ["14.45Fw!"]])
def test_preserve_mixed_or_uncertain_row(extra):
    page, gap = fixture(["PERM.", *extra, "(123)"])
    assert retain_suspicions(page, [gap]) == [gap]


def test_plain_text_alone_does_not_veto_suspicion():
    page, gap = fixture(["PERM.", "RETR."])
    assert retain_suspicions(page, [gap]) == [gap]
