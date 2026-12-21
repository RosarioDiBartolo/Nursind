import io

from core.errors import OptionalDependencyError


def download_into(drive, file_id: str, stream, logger=None, stop_event=None, *, retries=3) -> None:
    try:
        from googleapiclient.http import MediaIoBaseDownload
    except ModuleNotFoundError as exc:
        raise OptionalDependencyError(
            "Google Drive downloads require optional Google client dependencies. "
            "Install the 'google' extra to download remote files."
        ) from exc

    if logger:
        logger.debug("Starting download for %s", file_id)
    request = drive.files().get_media(fileId=file_id, supportsAllDrives=True)
    downloader = MediaIoBaseDownload(stream, request, chunksize=4 * 1024 * 1024)
    done = False
    try:
        while not done:
            if stop_event is not None and stop_event.is_set():
                raise InterruptedError("Download cancelled")
            _, done = downloader.next_chunk(num_retries=retries)
    except Exception as exc:
        if logger:
            logger.exception("Download failed for %s: %s", file_id, exc)
        raise
    if logger:
        logger.debug("Finished download for %s", file_id)


def download_file_stream(drive, file_id: str, logger=None) -> io.BytesIO:
    stream = io.BytesIO()
    try:
        download_into(drive, file_id, stream, logger=logger)
        stream.seek(0)
        return stream
    except BaseException:
        stream.close()
        raise


def download_file_bytes(drive, file_id: str, logger=None) -> bytes:
    stream = download_file_stream(drive, file_id, logger=logger)
    try:
        return stream.read()
    finally:
        stream.close()
