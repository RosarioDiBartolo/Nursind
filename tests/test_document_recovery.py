import pytest

from core.drive.fs_utils import atomic_output
from core.documents import task_workers
from core.documents.ocr_regions import raster_is_blank, recover_period_cell
from PIL import Image, ImageDraw
from tests.test_document_tasks import make_pdf, prepare


def test_atomic_publication_retries_access_error_and_preserves_original_on_exhaustion(tmp_path, monkeypatch):
    from core.drive import fs_utils
    path = tmp_path / "checkpoint.json"
    path.write_text("previous")
    original = fs_utils.os.replace
    attempts = []

    def transient(source, destination):
        attempts.append(1)
        if len(attempts) < 3:
            raise PermissionError("sharing violation")
        original(source, destination)

    monkeypatch.setattr(fs_utils.os, "replace", transient)
    monkeypatch.setattr(fs_utils.time, "sleep", lambda _: None)
    with atomic_output(path) as handle:
        handle.write("complete")
    assert path.read_text() == "complete"
    assert len(attempts) == 3
    monkeypatch.setattr(fs_utils.os, "replace", lambda *_: (_ for _ in ()).throw(PermissionError()))
    with pytest.raises(PermissionError):
        with atomic_output(path) as handle:
            handle.write("failed")
    assert path.read_text() == "complete"
    assert not list(tmp_path.glob(".write-*.tmp"))


def test_failed_range_retains_valid_independent_pages(tmp_path):
    source, options = prepare(tmp_path, make_pdf(2))
    directory = tmp_path / "pages"
    directory.mkdir()
    task_workers.extract_range(str(source), 1, 2, str(directory), options.ocr, .72, .08)
    (directory / "range-1-2.json").unlink()
    result = task_workers.assemble_document(
        {"file_id": "local::sample", "employee": "Test", "file_name": "source.pdf"},
        options, [("range", 1, 2)], "source", "signature", None, "context", str(directory),
        dependencies={"range": {"error": "PermissionError: manifest unavailable"}})
    assert result["status"] == "success"
    assert result["task_state"] == "completed"
    # A damaged page checkpoint must remain an explicit partial failure.
    (directory / "page-2.json").write_text("corrupt")
    result = task_workers.assemble_document(
        {"file_id": "local::sample", "employee": "Test", "file_name": "source.pdf"},
        options, [("range", 1, 2)], "source", "signature", None, "context", str(directory),
        dependencies={"range": {"error": "PermissionError: manifest unavailable"}})
    assert result["task_state"] == "partial"
    assert result["page_errors"][0]["page_no"] == 2


def test_sparse_printed_content_is_not_blank():
    image = Image.new("L", (1000, 1000), 255)
    assert raster_is_blank(image)
    ImageDraw.Draw(image).text((200, 200), "settembre 2022", fill=0)
    assert not raster_is_blank(image)


def test_period_cell_border_retry_keeps_body_words():
    image = Image.new("RGB", (800, 500), "white")
    ImageDraw.Draw(image).text((650, 20), "marzo 2021", fill="black")
    body = {"text": "E06:30", "x0": 5, "y0": 200, "x1": 50, "y1": 210, "word_index": 0}
    layout = {"height": 500, "page_no": 1, "words": [body], "lines": []}
    calls = []

    def recognize(crop, box, border):
        calls.append(box)
        texts = ["marzo", "2021"] if box[0] == int(800 * .805) else ["marzo202"]
        return {"words": [{"text": text, "x0": box[0] + i * 40, "y0": box[1],
                           "x1": box[0] + i * 40 + 35, "y1": box[3], "word_index": i}
                          for i, text in enumerate(texts)]}

    result = recover_period_cell(image, layout, recognize)
    assert result["period_header_recovered"] is True
    assert result["words"][0]["text"] == "E06:30"
    assert any(box[0] == int(800 * .805) for box in calls)
