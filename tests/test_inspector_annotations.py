from core.tools.inspector_annotations import AnnotationStore


def test_idempotent_annotation_import_preserves_existing_notes(tmp_path):
    store = AnnotationStore(tmp_path / "notes.json")
    reference = {"lot": "lot", "document_id": "doc", "page_no": 1, "layer": "page",
                 "review_revision": "old", "review_status": "PARTIAL"}
    payload = {"note": "draft", "reference": reference, "idempotent": True}
    first = store.add(payload)
    assert store.add(payload) == first
    assert store.list() == [first]
    second = store.add({**payload, "note": "another draft"})
    assert second["number"] == 2
    third = store.add({**payload, "idempotent": False})
    assert third["number"] == 3
    assert store.list() == [first, second, third]
