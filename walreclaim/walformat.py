"""Parsing of SQLite WAL files, independent of the live database.

Only the on-disk format is handled here: no SQLite connection is opened and
nothing outside the supplied byte ranges is read.
"""

from __future__ import annotations

import sqlite3
import struct
import urllib.parse
from dataclasses import dataclass, field

WAL_MAGIC_LE = 0x377F0682
WAL_MAGIC_BE = 0x377F0683
WAL_VERSION = 3007000
WAL_HEADER_SIZE = 32
FRAME_HEADER_SIZE = 24

MIN_PAGE_SIZE = 512
MAX_PAGE_SIZE = 65536
SQLITE_HEADER = b"SQLite format 3\x00"

# SQLite's own upper bound (SQLITE_MAX_PAGE_COUNT).
MAX_PAGE_COUNT = 1_073_741_823

# A recovered file is built from a stopped-database upload, capped by Flask.
# This second guard stops a bogus size field in a frame header from making us
# allocate an enormous image.
MAX_RECOVERED_BYTES = 512 * 1024 * 1024


class WalError(ValueError):
    """The uploaded WAL or main database is not usable."""


@dataclass(frozen=True)
class WalHeader:
    magic: int
    version: int
    page_size: int
    checkpoint_seq: int
    salt1: int
    salt2: int
    checksum1: int
    checksum2: int

    @property
    def checksum_order(self) -> str:
        # The magic's low bit records the byte order used for checksums.
        return "little" if self.magic == WAL_MAGIC_LE else "big"

    @property
    def compatible(self) -> bool:
        return self.magic in (WAL_MAGIC_LE, WAL_MAGIC_BE) and (
            MIN_PAGE_SIZE <= self.page_size <= MAX_PAGE_SIZE
        ) and (self.page_size & (self.page_size - 1)) == 0


@dataclass(frozen=True)
class Frame:
    index: int  # 1-based frame number within this WAL
    page_no: int
    db_size: int  # non-zero on the last frame of a commit
    page: bytes


@dataclass
class ScanResult:
    header: WalHeader
    frames: list[Frame] = field(default_factory=list)
    commits: list[Frame] = field(default_factory=list)
    stop_reason: str | None = None  # None means the WAL ended cleanly
    stop_frame: int | None = None

    @property
    def complete(self) -> bool:
        return self.stop_reason is None


def _checksum(data: bytes, s1: int, s2: int, order: str) -> tuple[int, int]:
    """SQLite's rolling WAL checksum over 8-byte units."""
    if len(data) % 8:
        data = data + b"\x00" * (8 - len(data) % 8)
    for i in range(0, len(data), 8):
        w0 = int.from_bytes(data[i : i + 4], order)
        w1 = int.from_bytes(data[i + 4 : i + 8], order)
        s1 = (s1 + w0 + s2) & 0xFFFFFFFF
        s2 = (s2 + w1 + s1) & 0xFFFFFFFF
    return s1, s2


def parse_header(wal: bytes) -> WalHeader:
    if len(wal) < WAL_HEADER_SIZE:
        raise WalError(
            f"WAL 文件过短（{len(wal)} 字节），至少需要 {WAL_HEADER_SIZE} 字节的头"
        )
    magic, version, page_size, seq, salt1, salt2, ck1, ck2 = struct.unpack(
        ">8I", wal[:WAL_HEADER_SIZE]
    )
    if magic not in (WAL_MAGIC_LE, WAL_MAGIC_BE):
        raise WalError(
            f"WAL 头无效：magic 为 0x{magic:08X}，既不是 0x{WAL_MAGIC_LE:08X} "
            f"也不是 0x{WAL_MAGIC_BE:08X}"
        )
    if version != WAL_VERSION:
        raise WalError(f"WAL 头无效：格式版本为 {version}，预期 {WAL_VERSION}")
    if (
        page_size < MIN_PAGE_SIZE
        or page_size > MAX_PAGE_SIZE
        or page_size & (page_size - 1)
    ):
        raise WalError(f"WAL 头无效：页大小为 {page_size}，必须是 512…65536 的 2 的幂")
    header = WalHeader(magic, version, page_size, seq, salt1, salt2, ck1, ck2)
    ck = _checksum(wal[:24], 0, 0, header.checksum_order)
    if ck != (ck1, ck2):
        raise WalError(
            "WAL 头无效：头校验和不匹配（文件可能损坏或不是 WAL 文件）"
        )
    return header


def scan(wal: bytes) -> ScanResult:
    """Walk frames from the start of the WAL until the first unusable one.

    Every accepted frame is checksummed with the previous frame's checksum,
    so a frame can only be trusted while every frame before it is intact.
    """
    header = parse_header(wal)
    result = ScanResult(header=header)
    order = header.checksum_order
    page_size = header.page_size

    prev1, prev2 = header.checksum1, header.checksum2
    offset = WAL_HEADER_SIZE
    index = 1
    limit = len(wal)
    while offset < limit:
        remaining = limit - offset
        if remaining < FRAME_HEADER_SIZE:
            result.stop_reason = "truncated"
            result.stop_frame = index
            return result
        page_no, db_size, salt1, salt2 = struct.unpack(
            ">4I", wal[offset : offset + 16]
        )
        frame_ck1, frame_ck2 = struct.unpack(
            ">2I", wal[offset + 16 : offset + FRAME_HEADER_SIZE]
        )
        if remaining < FRAME_HEADER_SIZE + page_size:
            result.stop_reason = "truncated"
            result.stop_frame = index
            return result
        if (salt1, salt2) != (header.salt1, header.salt2):
            # A different salt means the frame belongs to an older WAL
            # generation that was carried over before a reset.
            result.stop_reason = "old_generation"
            result.stop_frame = index
            return result
        page = wal[offset + FRAME_HEADER_SIZE : offset + FRAME_HEADER_SIZE + page_size]
        ck = _checksum(
            wal[offset : offset + 8] + page, prev1, prev2, order
        )
        if ck != (frame_ck1, frame_ck2):
            result.stop_reason = "checksum"
            result.stop_frame = index
            return result
        if page_no < 1 or page_no > MAX_PAGE_COUNT:
            result.stop_reason = "invalid"
            result.stop_frame = index
            return result
        if db_size > MAX_PAGE_COUNT:
            result.stop_reason = "invalid"
            result.stop_frame = index
            return result
        frame = Frame(index=index, page_no=page_no, db_size=db_size, page=page)
        result.frames.append(frame)
        if db_size:
            result.commits.append(frame)
        prev1, prev2 = ck
        offset += FRAME_HEADER_SIZE + page_size
        index += 1
    return result


def stop_message(result: ScanResult) -> str | None:
    if result.stop_reason is None:
        return None
    frame = result.stop_frame
    if result.stop_reason == "truncated":
        return (
            f"第 {frame} 帧不完整：帧头或页面数据被截断，WAL 在提交前中止。"
            "扫描已停止，此前的提交点保留。"
        )
    if result.stop_reason == "checksum":
        return (
            f"第 {frame} 帧校验失败：页面数据或帧头已损坏。"
            "扫描已停止，此前的提交点保留。"
        )
    if result.stop_reason == "old_generation":
        return (
            f"第 {frame} 帧来自旧轮次：其 salt 与 WAL 头不一致（WAL 曾被重置，"
            "残留了上一轮的帧）。扫描已停止，此前的提交点保留。"
        )
    return (
        f"第 {frame} 帧无效：页号或提交后的库大小超出 SQLite 允许范围。"
        "扫描已停止，此前的提交点保留。"
    )


def apply_frames(main: bytes, result: ScanResult, commit: Frame) -> bytes:
    """Replay frames through ``commit`` over a copy of the main database."""
    header = result.header
    page_size = header.page_size
    db_pages = commit.db_size

    if db_pages < 1:
        raise WalError("所选提交点记录的库大小无效")
    total = db_pages * page_size
    if total > MAX_RECOVERED_BYTES:
        raise WalError(
            f"所选提交点需要 {total} 字节，超过演练允许的 {MAX_RECOVERED_BYTES} 字节"
        )
    if len(main) < 100 or not main.startswith(SQLITE_HEADER):
        raise WalError("上传的主库不是 SQLite 数据库（缺少 SQLite 头）")
    main_page_size = struct.unpack(">H", main[16:18])[0]
    main_page_size = 65536 if main_page_size == 1 else main_page_size
    if main_page_size != page_size:
        raise WalError(
            f"主库页大小 {main_page_size} 与 WAL 页大小 {page_size} 不一致"
        )
    if len(main) % page_size:
        raise WalError(
            "主库大小不是 WAL 页大小的整数倍；请上传停机后原样取回的主库"
        )
    # The main file can legitimately be larger than the page count in its
    # header: a commit that shrinks the database is only reflected there once
    # the WAL is checkpointed.  Pages past the committed size are trimmed
    # below, exactly as SQLite does when it recovers from a WAL.
    image = bytearray(total)
    keep = min(len(main), total)
    image[:keep] = main[:keep]

    for frame in result.frames:
        if frame.index > commit.index:
            break
        if frame.page_no > db_pages:
            # SQLite discards pages beyond the size committed by this
            # transaction, so they must not be replayed into the image.
            continue
        start = (frame.page_no - 1) * page_size
        image[start : start + page_size] = frame.page

    struct.pack_into(">I", image, 28, db_pages)
    return bytes(image)


def write_standalone(path: Path, image: bytes) -> None:
    """Write the image in rollback-journal mode so no WAL is needed to open it."""
    header = bytearray(image)
    header[18] = 1  # journal mode: legacy (rollback journal)
    header[19] = 1
    struct.pack_into(">I", header, 24, 1)  # change counter
    # The version-valid-for number must match the change counter for a file
    # that has no associated journal/WAL.
    struct.pack_into(">I", header, 92, 1)
    path.write_bytes(bytes(header))


def integrity_check(path: Path) -> None:
    """Open the recovered file read-only and run ``PRAGMA integrity_check``."""
    quoted = urllib.parse.quote(path.as_posix(), safe="/")
    try:
        conn = sqlite3.connect(f"file:{quoted}?mode=ro", uri=True)
    except sqlite3.Error as exc:
        raise WalError(f"恢复库无法打开：{exc}") from exc
    try:
        rows = conn.execute("PRAGMA integrity_check").fetchall()
    except sqlite3.Error as exc:
        raise WalError(f"恢复库完整性检查失败：{exc}") from exc
    finally:
        conn.close()
    messages = [str(row[0]) for row in rows]
    if messages != ["ok"]:
        raise WalError("恢复库完整性检查失败：" + "；".join(messages[:5]))
