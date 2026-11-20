"""Ingestion: download NYC TLC source files and land them unchanged in the raw layer."""

from __future__ import annotations

import logging
import shutil
import tempfile
import time
from pathlib import Path
from urllib.parse import urlparse

import requests

from pipeline import config
from pipeline.storage import LakeStorage

log = logging.getLogger(__name__)

CHUNK_SIZE = 1024 * 1024  # 1 MiB
# The TLC CDN can reject requests without a browser-like User-Agent
HEADERS = {"User-Agent": "Mozilla/5.0 (nyc-taxi-data-lake pipeline)"}


class SourceNotAvailableError(RuntimeError):
    """The TLC has not published the requested month yet (or the URL is wrong)."""


def trip_source_url(base_url: str, year: int, month: int) -> str:
    return f"{base_url.rstrip('/')}/trip-data/yellow_tripdata_{year:04d}-{month:02d}.parquet"


def zone_source_url(base_url: str) -> str:
    return f"{base_url.rstrip('/')}/misc/{config.ZONE_LOOKUP_FILE}"


def download(url: str, dest: Path, retries: int = 3, backoff_seconds: float = 5.0) -> Path:
    """Stream a file to disk (never loads it fully into memory). Supports http(s):// and file://."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    parsed = urlparse(url)
    if parsed.scheme == "file":
        src = Path(parsed.path)
        if not src.exists():
            raise SourceNotAvailableError(f"Source file not found: {src}")
        shutil.copyfile(src, dest)
        return dest

    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=60, headers=HEADERS) as resp:
                if resp.status_code in (403, 404):
                    raise SourceNotAvailableError(f"{url} returned HTTP {resp.status_code}")
                resp.raise_for_status()
                with open(dest, "wb") as fh:
                    for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                        fh.write(chunk)
            return dest
        except SourceNotAvailableError:
            raise
        except requests.RequestException as exc:
            if attempt == retries:
                raise
            wait = backoff_seconds * attempt
            log.warning("Download failed (%s), retry %d/%d in %.0fs", exc, attempt, retries, wait)
            time.sleep(wait)
    raise RuntimeError("unreachable")


def ingest_zone_lookup(storage: LakeStorage | None = None, force: bool = False) -> dict:
    """Land the taxi zone lookup (reference data) once; it rarely changes."""
    storage = storage or LakeStorage()
    key = config.zone_lookup_key()
    if storage.exists(key) and not force:
        log.info("Zone lookup already in lake, skipping")
        return {"key": key, "skipped": True}
    with tempfile.TemporaryDirectory() as tmp:
        local = download(zone_source_url(storage.settings.tlc_base_url), Path(tmp) / "zones.csv")
        storage.upload_file(local, key)
    return {"key": key, "skipped": False}


def ingest_trips(year: int, month: int, storage: LakeStorage | None = None) -> dict:
    """Download one month of yellow taxi trips, validate it is readable parquet, land it in raw/."""
    storage = storage or LakeStorage()
    url = trip_source_url(storage.settings.tlc_base_url, year, month)
    key = config.raw_trip_key(year, month)
    log.info("Ingesting %s -> %s", url, key)

    with tempfile.TemporaryDirectory() as tmp:
        local = download(url, Path(tmp) / Path(key).name)
        num_rows = validate_parquet(local)
        if num_rows == 0:
            raise ValueError(f"Source file for {year}-{month:02d} has no rows")
        size_bytes = local.stat().st_size
        storage.upload_file(local, key)

    result = {
        "source_url": url,
        "raw_key": key,
        "raw_rows": num_rows,
        "raw_bytes": size_bytes,
    }
    log.info("Ingested %s rows (%.1f MB)", f"{num_rows:,}", size_bytes / 1e6)
    return result


def validate_parquet(path: Path) -> int:
    """Fail fast on a corrupt or partial download; return the row count from the footer."""
    with open(path, "rb") as fh:
        head = fh.read(4)
        fh.seek(-4, 2)
        tail = fh.read(4)
    if head != b"PAR1" or tail != b"PAR1":
        raise ValueError(f"{path.name} is not a complete Parquet file")
    try:
        import pyarrow.parquet as pq
    except ImportError:  # some runtimes ship without pyarrow; Spark re-validates on read
        return -1
    return pq.ParquetFile(path).metadata.num_rows
