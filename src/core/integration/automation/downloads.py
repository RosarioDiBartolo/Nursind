"""Validate and publish browser downloads without replacing existing submissions."""
import asyncio
import csv
import io
import json
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from zipfile import ZipFile

from core.pipeline.fingerprints import file_digest


logger = logging.getLogger(__name__)


def check_csv(path, zip_path):
    path = Path(path)
    if not path.is_file() or path.is_symlink():
        raise ValueError("CSV non disponibile o non sicuro")
    with ZipFile(zip_path) as archive:
        template = archive.read(Path(zip_path).with_suffix(".csv").name)
        manifest = json.loads(archive.read("manifest.json"))
    header = next(csv.reader(io.StringIO(template.decode("utf-8-sig"))))
    allowed = {(page["page_ref"], page["revision"]) for page in manifest["pages"]}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != header:
            raise ValueError("Intestazione CSV diversa dal template")
        ref_index, rev_index = header.index("page_ref"), header.index("revision")
        count = matches = 0
        for row in reader:
            if not row:
                continue
            if len(row) != len(header):
                raise ValueError("Numero colonne CSV non valido")
            count += 1
            matches += (row[ref_index], row[rev_index]) in allowed
        if count and not matches:
            raise ValueError("CSV senza riferimenti autorizzati per questo batch")
    # Row-level conflicts and dependencies remain the responsibility of collect.
    return count


def publish_csv(source, destination, zip_path):
    source, destination = Path(source), Path(destination)
    if destination.resolve() != destination or destination.is_symlink():
        raise ValueError("Destinazione CSV non sicura")
    if source.resolve() == destination:
        return check_csv(destination, zip_path)
    if source.is_symlink() or not source.is_file():
        raise ValueError("Download non sicuro")
    temporary = None
    try:
        # Stage a complete copy on the target filesystem, then publish without
        # ever replacing an existing operator submission (including a race).
        with NamedTemporaryFile(dir=destination.parent, prefix=".review-", delete=False) as out:
            temporary = Path(out.name)
            with source.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    out.write(block)
            out.flush()
            os.fsync(out.fileno())
        if file_digest(source) != file_digest(temporary):
            raise ValueError("Download ancora in scrittura")
        count = check_csv(temporary, zip_path)
        try:
            # Windows rename is atomic within this directory and refuses replacement.
            if os.name == "nt":
                os.rename(temporary, destination)
            else:
                os.link(temporary, destination)
        except FileExistsError:
            if destination.is_symlink() or file_digest(destination) != file_digest(temporary):
                raise ValueError("CSV già presente con contenuto differente")
        return count
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


async def wait_for_local_csv(downloads, destination, zip_path, *, timeout=60, interval=2):
    """Wait for an exact-name, stable local file and publish without overwriting.

    Chrome normally renames .crdownload only after completion. Two unchanged
    observations also guard against an ordinary file still being written.
    Never accept numbered copies or other filenames automatically.
    """
    if timeout <= 0 or interval <= 0:
        raise ValueError("Intervalli download non validi")
    destination = Path(destination)
    source = Path(downloads) / destination.name
    partial = source.with_name(source.name + ".crdownload")
    clock = asyncio.get_running_loop().time
    start = clock()
    deadline = start + timeout
    report_at = start + 10
    started = False
    previous = None
    while True:
        if source.is_symlink() or partial.is_symlink():
            raise ValueError("Download non sicuro")
        current = None
        if not partial.exists():
            try:
                stat = source.stat()
                if source.is_file():
                    current = (stat.st_size, stat.st_mtime_ns, stat.st_ino)
            except FileNotFoundError:
                pass
        if current is not None and current == previous:
            return await asyncio.to_thread(publish_csv, source, destination, zip_path)
        previous = current
        started |= current is not None or partial.exists()
        now = clock()
        if now >= report_at:
            logger.info("Review download | %s | %s | attesa=%.1fs", destination.stem,
                        "file non stabile" if started else "file assente", now - start)
            report_at = now + 10
        remaining = deadline - now
        if remaining <= 0:
            logger.warning("Review download | %s | timeout %.1fs | %s", destination.stem,
                           now - start, "file non stabile" if started else "file mai osservato")
            raise TimeoutError("CSV locale non disponibile o non stabile; verifica manuale")
        await asyncio.sleep(min(interval, remaining))


def reconcile(queue, downloads=None, *, pending_only=False):
    """Recognize local submissions and exact-name downloads; preserve conflicts."""
    for row in queue.rows():
        destination = Path(row["csv_path"])
        if pending_only and row["state"] == "COLLECTED" and destination.is_file():
            continue
        if row["state"] in ("DISPATCHING", "CHECKING", "DOWNLOAD_QUEUED", "DOWNLOADING"):
            continue
        if destination.exists():
            source = destination
        elif downloads is not None and (Path(downloads) / destination.name).is_file():
            source = Path(downloads) / destination.name
            if source.with_suffix(source.suffix + ".crdownload").exists():
                continue
        else:
            if row["state"] == "COLLECTED":
                queue.mark(row["batch_id"], "UNCERTAIN", error="submission_missing")
            elif row["chat_url"] and (row["error"] or "").startswith("local_csv:"):
                # The operator moved the conflicting file; the known chat can
                # now be checked again without overwriting anything.
                queue.mark(row["batch_id"], "UNCERTAIN", error="local_csv_cleared")
            continue
        try:
            publish_csv(source, destination, row["zip_path"])
        except (ValueError, OSError, csv.Error, KeyError) as exc:
            error = f"local_csv:{type(exc).__name__}"
            if row["state"] != "UNCERTAIN" or row["error"] != error:
                queue.mark(row["batch_id"], "UNCERTAIN", error=error)
                logger.warning("Review download | %s | CSV locale in conflitto; "
                               "preservato per verifica manuale", row["name"])
        else:
            if row["state"] != "COLLECTED":
                queue.mark(row["batch_id"], "COLLECTED")
