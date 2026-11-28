from io import BytesIO
import json

from reportlab.pdfgen.canvas import Canvas

from core.documents import quality
from core.documents.options import ExtractDocumentsFromIndexOptions
from core.documents.runtime import run_extraction
from core.pdf import extract_layout, extract_text, extract_text_vertical


def native_pdf():
    stream = BytesIO()
    canvas = Canvas(stream)
    for i in range(3):
        canvas.drawString(40, 750, f"RIEPILOGO PRESENZE MARZO 2024 pagina {i + 1}")
        canvas.drawString(40, 700, "01/03/2024 08:00 14:00")
        canvas.showPage()
    canvas.save()
    return stream.getvalue()


def test_native_document_reuses_pdf_parse_and_preserves_text_selection_and_layout(monkeypatch):
    data = native_pdf()
    expected = quality.select_best_text(
        extract_text(BytesIO(data)), lambda: extract_text_vertical(BytesIO(data)), 1.0, 0.08
    )
    layout = extract_layout(data)
    original = quality.pdfplumber.open
    opened = []

    def tracked_open(*args, **kwargs):
        opened.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(quality.pdfplumber, "open", tracked_open)
    result = quality.extract_best_text(data, 1.0, 0.08, include_layout=True)
    assert result.pop("layout") == layout
    assert result == expected
    assert len(opened) == 1


def test_parallel_local_run_writes_all_documents_and_resumes_without_reprocessing(tmp_path):
    source = tmp_path / "sample.pdf"
    source.write_bytes(native_pdf())
    index = tmp_path / "source.json"
    index.write_text(json.dumps({
        "root_id": "local", "generated_at": "2026-11-28T00:00:00Z",
        "employee_count": 1, "total_files": 5,
        "files": {f"local::{i}": {"file_id": f"local::{i}", "file_name": f"{i}.pdf",
                           "employee": "Test", "local": True, "drive_path": str(source)}
                  for i in range(5)},
    }), encoding="utf-8")
    options = ExtractDocumentsFromIndexOptions(
        out=str(tmp_path / "output"), index=str(index), included="included.json",
        excluded="excluded.json", download_workers=2, extract_workers=2, max_in_flight=2,
    )
    report = run_extraction(options, auto_load_creds=False, return_report=True)
    assert report["stats"]["succeeded"] == 5
    assert report["stats"]["failed"] == 0
    for item in report["items"]:
        payload = json.loads((tmp_path / "output" / item["doc_json"]).read_bytes())
        assert payload["document"]["page_count"] == 3
        assert "08:00 14:00" in payload["document"]["full_text"]
    resumed = run_extraction(options, auto_load_creds=False, return_report=True)
    assert resumed["stats"]["queued"] == 0
    assert resumed["stats"]["skipped_included"] == 5
