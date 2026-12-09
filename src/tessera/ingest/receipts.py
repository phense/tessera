"""Compressed raw receipt store with atomic writes and SHA-256 verification."""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import os
import uuid
import zlib
from pathlib import Path

from tessera.errors import StorageError
from tessera.models import ParseStatus, Receipt
from tessera.storage.parquet import sanitize_segment

__all__ = ["ReceiptStore", "decompress_gzip_all"]

_GZIP_MAGIC = b"\x1f\x8b"


def decompress_gzip_all(data: bytes, *, max_bytes: int = 256 * 1024 * 1024) -> bytes:
    """Decompress plain or multi-member gzip payloads safely with a size cap (EC-13)."""
    if not data.startswith(_GZIP_MAGIC):
        return data
    out = bytearray()
    remaining = data
    while remaining:
        dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
        chunk = dec.decompress(remaining, max_bytes - len(out) + 1)
        out.extend(chunk)
        if len(out) > max_bytes:
            raise StorageError(f"Decompressed payload exceeds cap ({max_bytes} bytes)")
        if not dec.eof:
            raise StorageError("Truncated gzip stream")
        remaining = dec.unused_data
    return bytes(out)


class ReceiptStore:
    """Stores raw provider responses compressed under receipts/<source>/<endpoint>/<YYYY>/<MM>/."""

    def __init__(self, receipts_dir: Path) -> None:
        self.root = Path(receipts_dir)
        self.root.mkdir(parents=True, exist_ok=True)

    def save(
        self,
        *,
        source: str,
        endpoint: str,
        request_key: str,
        raw_body: bytes,
        http_status: int,
        captured_at: dt.datetime,
        parse_status: ParseStatus = ParseStatus.OK,
        receipt_id: str | None = None,
    ) -> Receipt:
        """Atomically write compressed raw bytes and return immutable Receipt metadata."""
        rid = receipt_id or uuid.uuid4().hex
        src = sanitize_segment(source.lower())
        ep = sanitize_segment(endpoint.lower())
        cap = captured_at.astimezone(dt.UTC)
        rel = Path(src) / ep / f"{cap.year:04d}" / f"{cap.month:02d}" / f"{rid}.gz"
        target = self.root / rel
        target.parent.mkdir(parents=True, exist_ok=True)

        sha = hashlib.sha256(raw_body).hexdigest()
        compressed = gzip.compress(raw_body, compresslevel=6)
        tmp = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
        try:
            tmp.write_bytes(compressed)
            os.replace(tmp, target)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise

        return Receipt(
            receipt_id=rid,
            source=source.lower(),
            endpoint=endpoint.lower(),
            request_key=request_key,
            captured_at=cap,
            http_status=http_status,
            sha256=sha,
            body_bytes=len(raw_body),
            file_path=str(rel),
            parse_status=parse_status,
        )

    def load_raw(self, receipt: Receipt) -> bytes:
        """Load, decompress, and SHA-256-verify a stored raw receipt."""
        path = Path(receipt.file_path)
        if not path.is_absolute():
            path = self.root / path
        if not path.is_file():
            raise StorageError(f"Receipt file missing: {path}")
        raw = decompress_gzip_all(path.read_bytes())
        actual = hashlib.sha256(raw).hexdigest()
        if actual != receipt.sha256:
            raise StorageError(
                f"Receipt {receipt.receipt_id} SHA-256 mismatch "
                f"(expected {receipt.sha256}, got {actual})"
            )
        return raw
