from __future__ import annotations

import os
from typing import Iterable, List, Tuple

from core.drive.archive_utils import (
    BadZipFile,
    build_archive_member_id,
    list_pdf_members,
)
from core.drive.downloads import download_file_bytes
from core.drive.drive_client import get_drive_service, list_children
from core.drive.logging_utils import get_logger
from core.pipeline.fingerprints import fingerprint
from core.drive.names import normalize_term, is_macos_metadata

logger = get_logger()

PDF_MIME = "application/pdf"
ZIP_MIME_TYPES = {"application/zip", "application/x-zip-compressed"}
FOLDER_MIME = "application/vnd.google-apps.folder"


def find_excluding_term(value: str, exclude_terms: Iterable[str]) -> str | None:
    if not exclude_terms:
        return None
    normalized = normalize_term(value)
    for term in exclude_terms:
        if term == normalized:
            return term
    return None


def folder_excluded(name: str, exclude_terms: Iterable[str]) -> str | None:
    return "macos_metadata" if is_macos_metadata(name) else find_excluding_term(name, exclude_terms)


def file_excluded(filename: str, exclude_terms: Iterable[str]) -> str | None:
    if is_macos_metadata(filename):
        return "macos_metadata"
    if not exclude_terms:
        return None
    n = filename.lower()
    for term in exclude_terms:
        if term in n:
            return term
    return None


def _is_pdf_or_zip(item: dict) -> bool:
    mime_type = item.get("mimeType")
    if mime_type == PDF_MIME:
        return True
    if mime_type in ZIP_MIME_TYPES:
        return True
    name = (item.get("name") or "").lower()
    return name.endswith(".zip")


def revision(item, member=None):
    fields = {k: item[k] for k in ("id", "version", "modifiedTime", "md5Checksum", "size") if k in item}
    return fingerprint([fields, member]) if len(fields) > 1 else None


def collect_files_recursive(
    drive,
    emp: dict,
    exclude_terms: Iterable[str],
    *,
    root_prefix: str | None = None,
) -> Tuple[List[dict], List[dict], List[dict]]:
    base_path = f"/{emp['name']}" if not root_prefix else f"/{root_prefix}/{emp['name']}"
    stack = [(emp["id"], emp["name"], base_path)]
    files: List[dict] = []
    excluded_folders: List[dict] = []
    filtered_files: List[dict] = []

    while stack:
        fid, name, path = stack.pop()
        term = folder_excluded(name, exclude_terms)
        if term:
            excluded_folders.append(
                {
                    "local": False,
                    "file_id": fid,
                    "file_name": name,
                    "drive_path": path,
                    "type": "folder",
                    "reason": term,
                }
            )
            continue
        for item in list_children(drive, fid):
            if item["mimeType"] == FOLDER_MIME:
                child_path = f"{path}/{item['name']}"
                stack.append((item["id"], item["name"], child_path))
            elif _is_pdf_or_zip(item):
                mime_type = item.get("mimeType")
                file_path = f"{path}/{item['name']}"
                if is_macos_metadata(item["name"]):
                    filtered_files.append(
                        {
                            "employee": emp["name"],
                            "employee_id": emp["id"],
                            "local": False,
                            "file_id": item["id"],
                            "file_name": item["name"],
                            "drive_path": file_path,
                            "type": "file",
                            "reason": "macos_metadata",
                        }
                    )
                    continue
                is_zip = mime_type in ZIP_MIME_TYPES or (item.get("name") or "").lower().endswith(
                    ".zip"
                )
                if not is_zip and str(item.get("size", "")) == "0":
                    # Confirmed empty originals cannot be parsed; retain their identity in filtered Scan.
                    filtered_files.append({"employee": emp["name"], "employee_id": emp["id"],
                        "local": False, "file_id": item["id"], "file_name": item["name"],
                        "drive_path": file_path, "type": "file", "reason": "empty_pdf_source"})
                    continue
                if not is_zip:
                    files.append(
                        {
                            "local": False,
                            "file_id": item["id"],
                            "file_name": item["name"],
                            "drive_path": file_path,
                            "source_revision": revision(item),
                        }
                    )
                    continue
                try:
                    zip_bytes = download_file_bytes(drive, item["id"], logger=logger)
                    members = list_pdf_members(zip_bytes)
                except BadZipFile:
                    logger.warning("Scan: invalid ZIP skipped")
                    filtered_files.append(
                        {
                            "employee": emp["name"],
                            "local": False,
                            "file_id": item["id"],
                            "file_name": item["name"],
                            "drive_path": file_path,
                            "type": "file",
                            "reason": "invalid_zip_archive",
                        }
                    )
                    continue
                except Exception:
                    raise RuntimeError("zip_scan_error") from None

                if not members:
                    filtered_files.append(
                        {
                            "employee": emp["name"],
                            "local": False,
                            "file_id": item["id"],
                            "file_name": item["name"],
                            "drive_path": file_path,
                            "type": "file",
                            "reason": "zip_no_pdf_members",
                        }
                    )
                    continue

                for member_path in members:
                    member_name = os.path.basename(member_path)
                    files.append(
                        {
                            "type": "zip_member",
                            "local": False,
                            "employee": emp["name"],
                            "file_id": build_archive_member_id(item["id"], member_path),
                            "file_name": member_name,
                            "drive_path": f"{file_path}/{member_path}",
                            "source_revision": revision(item, member_path),
                        }
                    )

    return files, excluded_folders, filtered_files


def build_folder_report(
    creds, emp: dict, exclude_terms: Iterable[str], *, root_prefix: str | None = None
) -> dict:
    drive = get_drive_service(creds)
    files, excluded_folders, pre_filtered_files = collect_files_recursive(
        drive, emp, exclude_terms, root_prefix=root_prefix
    )
    included: List[dict] = []
    filtered: List[dict] = list(pre_filtered_files)

    for item in files:
        fname = item["file_name"]
        term = file_excluded(fname, exclude_terms)
        payload = {
            "employee": emp["name"],
            "employee_id": emp["id"],
            "local": False,
            "file_id": item["file_id"],
            "file_name": fname,
            "drive_path": item.get("drive_path"),
            "source_revision": item.get("source_revision"),
            "type": "file",
        }
        if term:
            payload["reason"] = term
            filtered.append(payload)
        else:
            included.append(payload)

    filtered.extend(
        [
            {
                "employee": emp["name"],
                "employee_id": emp["id"],
                "local": False,
                "file_id": item["file_id"],
                "file_name": item["file_name"],
                "drive_path": item.get("drive_path"),
                "type": "folder",
                "reason": item.get("reason"),
            }
            for item in excluded_folders
        ]
    )

    return {
        "employee": emp["name"],
        "employee_id": emp["id"],
        "counts": {
            "included": len(included),
            "filtered_files": len([f for f in filtered if f.get("type") == "file"]),
            "filtered_folders": len([f for f in filtered if f.get("type") == "folder"]),
        },
        "included": included,
        "filtered": filtered,
    }
