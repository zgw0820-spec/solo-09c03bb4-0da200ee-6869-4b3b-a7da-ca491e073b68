"""WAL 与交接状态的持久化层（磁盘索引 + 流式读取）。

磁盘布局（DATA_DIR 下）：
  wal.log            共享预写日志，长度前缀帧格式（见下）
  wal.index          定长磁盘索引：每条记录 8 字节，big-endian 帧起始偏移
  wal.log.tear       上次崩溃时被截断的不完整帧（诊断用，不参与重放）
  state.json         当前任期 + 历次交接记录，原子替换写入

WAL 帧格式（单条记录一帧）：
  MAGIC(4B) | payload_len(4B, big-endian) | payload(payload_len B JSON)

索引记录 i（从 0 开始，对应 LSN i+1）保存该帧在 wal.log 中的起始偏移。
索引完全放在磁盘上，进程内只保留计数器，因此常驻内存不随日志历史增长。
读取时用 os.pread 直接定位帧：第 i 条只需要读索引记录 + 该帧本身，
不需要扫描历史，也没有额外的 WAL 帧扫描。索引缺失或落后时，
启动恢复会按帧边界补齐（逐帧扫描，内存与历史长度无关）。

只写入完整帧并 fsync 的记录才算 durable；末尾不完整帧在重启时截断，
模拟"停在落盘前的旧写"不会进入日志，也不会拖住接管。
"""

from __future__ import annotations

import json
import os
import threading
from dataclasses import asdict, dataclass, field
from typing import BinaryIO, Iterator, Optional

MAGIC = b"WAL1"
HEADER_LEN = 8
INDEX_RECORD_LEN = 8
_INDEX_BATCH = 256            # 每次 pread 读取的索引条数
_RAW_WINDOW_MAX = 1024 * 1024  # 单次 WAL 窗口上限（1 MiB，与返回条数无关）
_TEAR_CHUNK = 64 * 1024


@dataclass
class LogEntry:
    index: int          # 日志下标（从 1 开始，单调递增）
    term: int           # 该记录由哪个任期的主机追加
    payload: dict       # 业务内容
    lsn: int            # 日志序列号；本演练中 lsn == index，即重放截止位置


@dataclass
class Handoff:
    """一次成功接管（交接）的记录。"""

    term: int                       # 交接产生的新一届任期
    cutoff_lsn: int                 # 重放截止位置（含已 fsync 未回执的记录）
    from_term: int                  # 接管方看到的旧任期
    reason: str = "takeover"


@dataclass
class PersistedState:
    current_term: int = 0
    handoffs: list[Handoff] = field(default_factory=list)


class _IndexMismatch(Exception):
    """索引与 WAL 不一致，需要整体重建。"""


class WalStore:
    """线程安全的 WAL + 状态存储。

    追加路径在 ``self._lock`` 下串行化（分配 LSN + 写帧 + fsync + 写索引）。
    读取路径只依赖不可变的已落盘帧与磁盘索引，使用 ``os.pread`` 定位读取，
    不持有锁，因此慢客户端流式补拉不会阻塞追加或下一次接管。
    """

    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.wal_path = os.path.join(self.data_dir, "wal.log")
        self.index_path = os.path.join(self.data_dir, "wal.index")
        self.tear_path = os.path.join(self.data_dir, "wal.log.tear")
        self.state_path = os.path.join(self.data_dir, "state.json")
        self.tmp_state_path = os.path.join(self.data_dir, "state.json.tmp")

        self._lock = threading.RLock()
        self._state = PersistedState()
        self._wal_file: Optional[BinaryIO] = None
        self._read_fd: Optional[int] = None
        self._index_fd: Optional[int] = None

        # O(1) 计数：日志条数、WAL 末尾偏移、已建索引条数/偏移。
        self._count = 0
        self._wal_end = 0
        self._indexed_count = 0
        self._index_end = 0
        self._index_ok = True
        self._index_generation = 0

        self._recover_wal()
        self._load_state()

    def close(self) -> None:
        """关闭 WAL/索引文件句柄（测试/优雅停机用）。"""
        with self._lock:
            if self._wal_file is not None and not self._wal_file.closed:
                self._wal_file.flush()
                os.fsync(self._wal_file.fileno())
                self._wal_file.close()
            self._wal_file = None
            if self._index_fd is not None:
                try:
                    os.fsync(self._index_fd)
                except OSError:
                    pass
                os.close(self._index_fd)
                self._index_fd = None
            if self._read_fd is not None:
                os.close(self._read_fd)
                self._read_fd = None

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    # ------------------------------------------------------------------ WAL
    def _recover_wal(self) -> None:
        """启动恢复：校验/补齐磁盘索引，截断并隔离尾部不完整帧。

        整个恢复过程逐帧处理，内存与历史长度无关：
          * 索引缺失（旧数据卷）或损坏：从头扫描 WAL 重建索引；
          * 索引有效但落后（上次崩溃前已 fsync、索引还没写）：只扫描尾部；
          * 尾部半帧：追加到 wal.log.tear 并把 WAL 截到最后一条完整记录。
        """
        if not os.path.exists(self.wal_path):
            with open(self.wal_path, "wb"):
                pass

        wal_fd = os.open(self.wal_path, os.O_RDONLY)
        idx_fd = os.open(self.index_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            wal_size = os.fstat(wal_fd).st_size
            idx_size = os.fstat(idx_fd).st_size
            if idx_size % INDEX_RECORD_LEN:
                idx_size -= idx_size % INDEX_RECORD_LEN
                os.ftruncate(idx_fd, idx_size)

            verified: Optional[tuple[int, int]] = None
            if idx_size > 0:
                verified = self._verify_index_tail(
                    wal_fd, idx_fd, idx_size // INDEX_RECORD_LEN, wal_size
                )
            elif wal_size == 0:
                verified = (0, 0)

            if verified is None:
                count, end = self._rebuild_index(wal_fd, idx_fd, wal_size)
            else:
                try:
                    count, end = self._recover_tail(
                        wal_fd, idx_fd, verified[0], verified[1], wal_size
                    )
                except _IndexMismatch:
                    count, end = self._rebuild_index(wal_fd, idx_fd, wal_size)

            os.ftruncate(idx_fd, count * INDEX_RECORD_LEN)
            os.fsync(idx_fd)
        finally:
            os.close(wal_fd)
            os.close(idx_fd)

        self._wal_file = open(self.wal_path, "a+b")
        self._wal_file.seek(0, os.SEEK_END)
        self._read_fd = os.open(self.wal_path, os.O_RDONLY)
        self._index_fd = os.open(self.index_path, os.O_RDWR)

        self._count = count
        self._wal_end = end
        self._indexed_count = count
        self._index_end = end
        self._index_ok = True

    @staticmethod
    def _pwrite_all(fd: int, data: bytes, pos: int) -> None:
        view = memoryview(data)
        written = 0
        while written < len(view):
            n = os.pwrite(fd, view[written:], pos + written)
            if n <= 0:
                raise OSError("short write to wal.index")
            written += n

    class _BatchedIndexWriter:
        """重建索引时的定长缓冲写：内存固定为 _INDEX_FLUSH 字节。"""

        _INDEX_FLUSH = 4096

        def __init__(self, fd: int, start_count: int):
            self._fd = fd
            self._buf = bytearray()
            self._pos = start_count * INDEX_RECORD_LEN

        def add(self, offset: int) -> None:
            self._buf += offset.to_bytes(INDEX_RECORD_LEN, "big")
            if len(self._buf) >= self._INDEX_FLUSH:
                self.flush()

        def flush(self) -> None:
            if not self._buf:
                return
            WalStore._pwrite_all(self._fd, bytes(self._buf), self._pos)
            self._pos += len(self._buf)
            self._buf.clear()

    @staticmethod
    def _read_frame(
        fd: int, offset: int, wal_size: int
    ) -> Optional[tuple[dict, int]]:
        """读取并校验 offset 处的一帧；不完整/损坏返回 None。"""
        if offset < 0 or offset + HEADER_LEN > wal_size:
            return None
        header = os.pread(fd, HEADER_LEN, offset)
        if len(header) < HEADER_LEN or header[:4] != MAGIC:
            return None
        payload_len = int.from_bytes(header[4:8], "big")
        frame_end = offset + HEADER_LEN + payload_len
        if frame_end > wal_size:
            return None
        body = os.pread(fd, payload_len, offset + HEADER_LEN)
        if len(body) < payload_len:
            return None
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        if not isinstance(payload, dict):
            return None
        return payload, frame_end

    def _verify_index_tail(
        self, wal_fd: int, idx_fd: int, count: int, wal_size: int
    ) -> Optional[tuple[int, int]]:
        """抽查索引首/末记录是否与 WAL 对齐；返回 (count, WAL 末偏移)。"""
        if count <= 0 or wal_size == 0:
            return None
        first = os.pread(idx_fd, INDEX_RECORD_LEN, 0)
        if len(first) < INDEX_RECORD_LEN or int.from_bytes(first, "big") != 0:
            return None

        if count > 1:
            prev_raw = os.pread(idx_fd, INDEX_RECORD_LEN, (count - 2) * INDEX_RECORD_LEN)
            if len(prev_raw) < INDEX_RECORD_LEN:
                return None
            prev_off = int.from_bytes(prev_raw, "big")
            prev_frame = self._read_frame(wal_fd, prev_off, wal_size)
            if prev_frame is None:
                return None
            prev_payload, prev_end = prev_frame
            if prev_payload.get("index") != count - 1 or prev_payload.get("lsn") != count - 1:
                return None
        else:
            prev_end = 0

        last_raw = os.pread(idx_fd, INDEX_RECORD_LEN, (count - 1) * INDEX_RECORD_LEN)
        if len(last_raw) < INDEX_RECORD_LEN:
            return None
        last_off = int.from_bytes(last_raw, "big")
        if last_off != prev_end:
            return None
        last_frame = self._read_frame(wal_fd, last_off, wal_size)
        if last_frame is None:
            return None
        last_payload, last_end = last_frame
        if last_payload.get("index") != count or last_payload.get("lsn") != count:
            return None
        return count, last_end

    def _recover_tail(
        self, wal_fd: int, idx_fd: int, count: int, end: int, wal_size: int
    ) -> tuple[int, int]:
        """索引有效但可能落后：从索引末尾逐帧补齐，尾部半帧隔离并截断。"""
        offset = end
        batch = self._BatchedIndexWriter(idx_fd, count)
        while offset < wal_size:
            frame = self._read_frame(wal_fd, offset, wal_size)
            if frame is None:
                break  # 尾部半帧 / 损坏帧
            payload, frame_end = frame
            if payload.get("index") != count + 1 or payload.get("lsn") != count + 1:
                # 完整帧但编号不接续：索引本身不可信，交给整体重建
                raise _IndexMismatch
            batch.add(offset)
            count += 1
            offset = frame_end
        batch.flush()

        if offset < wal_size:
            self._quarantine_tail(wal_fd, offset, wal_size)
            self._truncate_wal(offset)
        os.ftruncate(idx_fd, count * INDEX_RECORD_LEN)
        return count, offset

    def _rebuild_index(
        self, wal_fd: int, idx_fd: int, wal_size: int
    ) -> tuple[int, int]:
        """从零逐帧扫描 WAL，重建磁盘索引；内存不随历史增长。"""
        os.ftruncate(idx_fd, 0)
        offset = 0
        count = 0
        batch = self._BatchedIndexWriter(idx_fd, 0)
        while offset < wal_size:
            frame = self._read_frame(wal_fd, offset, wal_size)
            if frame is None:
                break
            payload, frame_end = frame
            if payload.get("index") != count + 1 or payload.get("lsn") != count + 1:
                break
            batch.add(offset)
            count += 1
            offset = frame_end
        batch.flush()

        if offset < wal_size:
            self._quarantine_tail(wal_fd, offset, wal_size)
            self._truncate_wal(offset)
        os.ftruncate(idx_fd, count * INDEX_RECORD_LEN)
        return count, offset

    def _quarantine_tail(self, wal_fd: int, start: int, end: int) -> None:
        """把尾部半帧按块追加到 tear 文件，避免一次性读入内存。"""
        with open(self.tear_path, "ab") as tear:
            pos = start
            while pos < end:
                chunk = os.pread(wal_fd, min(_TEAR_CHUNK, end - pos), pos)
                if not chunk:
                    break
                tear.write(chunk)
                pos += len(chunk)
            tear.flush()
            os.fsync(tear.fileno())

    def _truncate_wal(self, end: int) -> None:
        fd = os.open(self.wal_path, os.O_RDWR)
        try:
            os.ftruncate(fd, end)
            os.fsync(fd)
        finally:
            os.close(fd)

    # -------------------------------------------------------------- indexes
    def _repair_index_locked(self) -> None:
        """索引写入失败后的自愈：从最后一条已索引记录继续补齐。"""
        if self._index_ok:
            return
        assert self._index_fd is not None
        os.ftruncate(self._index_fd, self._indexed_count * INDEX_RECORD_LEN)
        offset = self._index_end
        count = self._indexed_count
        assert self._read_fd is not None
        while offset < self._wal_end:
            frame = self._read_frame(self._read_fd, offset, self._wal_end)
            if frame is None:
                break
            payload, frame_end = frame
            if payload.get("index") != count + 1 or payload.get("lsn") != count + 1:
                break
            self._pwrite_all(
                self._index_fd, offset.to_bytes(INDEX_RECORD_LEN, "big"),
                count * INDEX_RECORD_LEN,
            )
            count += 1
            offset = frame_end
        if count != self._count:
            raise OSError("wal.index 自愈失败：WAL 尾部记录不完整")
        self._indexed_count = count
        self._index_end = offset
        self._index_ok = True

    def _rebuild_index_locked(self) -> None:
        """按 WAL 全量重建磁盘索引（仅在校验发现索引损坏时使用）。

        逐帧扫描并批量写索引，内存固定为一个批次，与历史长度无关。
        """
        assert self._index_fd is not None and self._read_fd is not None
        wal_size = self._wal_end
        os.ftruncate(self._index_fd, 0)
        self._indexed_count = 0
        self._index_end = 0
        offset = 0
        count = 0
        batch = self._BatchedIndexWriter(self._index_fd, 0)
        while offset < wal_size:
            frame = self._read_frame(self._read_fd, offset, wal_size)
            if frame is None:
                break
            payload, frame_end = frame
            if payload.get("index") != count + 1 or payload.get("lsn") != count + 1:
                break
            batch.add(offset)
            count += 1
            offset = frame_end
        batch.flush()
        self._indexed_count = count
        self._index_end = offset
        if count != self._count:
            raise OSError("wal.index 重建失败：WAL 与已确认记录数不一致")
        self._index_ok = True

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    @property
    def durable_index(self) -> int:
        with self._lock:
            self._repair_index_locked()
            return self._count

    def append_frame(self, term: int, payload: dict) -> LogEntry:
        """追加一帧并 fsync。调用方必须持有 lock（保证 LSN 分配与落盘串行）。"""
        self._repair_index_locked()
        lsn = self._count + 1
        entry = LogEntry(index=lsn, term=term, payload=payload, lsn=lsn)
        body = json.dumps(asdict(entry), ensure_ascii=False).encode("utf-8")
        frame = MAGIC + len(body).to_bytes(4, "big") + body

        assert self._wal_file is not None
        offset = self._wal_end
        self._wal_file.write(frame)
        self._wal_file.flush()
        os.fsync(self._wal_file.fileno())

        # 索引是派生数据：先 WAL fsync 再写索引。索引条目必须在发布新
        # LSN 之前写到磁盘，否则并发读者可能看到"有记录、没索引"的窗口。
        # 崩溃时最多是索引落后，启动时扫描尾部即可补齐，无需每条 fsync。
        index_error = False
        try:
            assert self._index_fd is not None
            self._pwrite_all(
                self._index_fd, offset.to_bytes(INDEX_RECORD_LEN, "big"),
                (lsn - 1) * INDEX_RECORD_LEN,
            )
            self._indexed_count = lsn
            self._index_end = offset + len(frame)
        except OSError:
            # 帧已 durable，不能回退 LSN；标记索引落后，下次访问时自愈。
            index_error = True
        # 发布顺序：先扩 WAL 可读范围，再发布条数。读者以 _count 为快照
        # 上界时，_wal_end 一定已经覆盖对应帧。
        self._wal_end = offset + len(frame)
        self._count = lsn
        if index_error:
            self._index_ok = False
        return entry

    # -------------------------------------------------------------- readers
    def _read_raw_batch(
        self, start_lsn: int, stop_lsn: int
    ) -> tuple[list[memoryview], int]:
        """成批取出连续记录的 JSON 帧体。

        一次 pread 读一批索引，再一次 pread 读出这批帧覆盖的 WAL 区间，
        然后按帧头切片。系统调用约为 3 次/批而不是 2 次/条，
        缓冲区上限为 ``_RAW_WINDOW_MAX``，与返回条数无关。
        """
        assert self._index_fd is not None and self._read_fd is not None
        count = min(_INDEX_BATCH, stop_lsn - start_lsn + 1)
        idx = os.pread(
            self._index_fd,
            count * INDEX_RECORD_LEN,
            (start_lsn - 1) * INDEX_RECORD_LEN,
        )
        if len(idx) < count * INDEX_RECORD_LEN:
            raise OSError(f"wal.index 缺少 LSN {start_lsn} 起的索引记录")
        offsets = [
            int.from_bytes(idx[i * 8:(i + 1) * 8], "big") for i in range(count)
        ]
        first = offsets[0]
        if first < 0 or first + HEADER_LEN > self._wal_end:
            raise OSError(f"WAL 中 LSN {start_lsn} 的帧头不完整")
        for prev, nxt in zip(offsets, offsets[1:]):
            if nxt <= prev:
                raise OSError("wal.index 偏移不单调递增")

        # 每批只解析首帧做编号校验，成本可忽略；能发现索引整体错位。
        head_frame = self._read_frame(self._read_fd, first, self._wal_end)
        if head_frame is None:
            raise OSError(f"WAL 中 LSN {start_lsn} 的帧不完整")
        head_payload, _ = head_frame
        if (
            head_payload.get("index") != start_lsn
            or head_payload.get("lsn") != start_lsn
        ):
            raise OSError(f"wal.index 与 WAL 不一致：LSN {start_lsn}")

        if start_lsn + count <= self._count:
            nxt_raw = os.pread(
                self._index_fd,
                INDEX_RECORD_LEN,
                (start_lsn + count - 1) * INDEX_RECORD_LEN,
            )
            window_end = (
                int.from_bytes(nxt_raw, "big")
                if len(nxt_raw) == INDEX_RECORD_LEN
                else self._wal_end
            )
            if window_end <= first:
                raise OSError("wal.index 偏移不单调递增")
        else:
            window_end = self._wal_end
        window_end = min(window_end, self._wal_end, first + _RAW_WINDOW_MAX)

        data = os.pread(self._read_fd, window_end - first, first)
        view = memoryview(data)
        bodies: list[memoryview] = []
        for i, off in enumerate(offsets):
            rel = off - first
            if rel + HEADER_LEN > len(data):
                break  # 窗口装不下这一帧：留到下一批
            if data[rel:rel + 4] != MAGIC:
                raise OSError(f"WAL 中 LSN {start_lsn + i} 的帧标记损坏")
            payload_len = int.from_bytes(data[rel + 4:rel + 8], "big")
            end = rel + HEADER_LEN + payload_len
            if end > self._wal_end:
                raise OSError(f"WAL 中 LSN {start_lsn + i} 的帧不完整")
            if end > len(data):
                if i == 0:
                    # 单帧大于窗口上限：单独读这一帧，保证仍然只占一份内存
                    body = os.pread(self._read_fd, payload_len, off + HEADER_LEN)
                    if len(body) < payload_len:
                        raise OSError(f"WAL 中 LSN {start_lsn} 的帧体不完整")
                    return [memoryview(body)], 1
                break
            bodies.append(view[rel + HEADER_LEN:end])
        if not bodies:
            raise OSError(f"WAL 中 LSN {start_lsn} 的帧不可读")
        return bodies, len(bodies)

    def _iter_range_raw(self, start: int, stop: int) -> Iterator[memoryview]:
        lsn = start
        while lsn <= stop:
            generation = self._index_generation
            try:
                bodies, n = self._read_raw_batch(lsn, stop)
            except OSError:
                # 与 _read_entry 相同的自愈：重建一次索引后重试本批。
                self._acquire_index_generation(generation)
                bodies, n = self._read_raw_batch(lsn, stop)
            yield from bodies
            lsn += n

    def iter_range_raw(self, start: int, stop: int) -> Iterator[memoryview]:
        """流式产出 [start, stop] 的 JSON 帧体；内存与区间长度无关。

        帧体本身就是 ``{"index":..,"term":..,"payload":..,"lsn":..}``，
        直接转发即可，省掉逐条 json.loads + json.dumps 的 CPU 与临时对象。
        """
        return self._iter_range_raw(start, stop)

    def _read_entry_raw(self, lsn: int) -> LogEntry:
        """按 LSN 定位并读取单条记录（无锁，使用不可变的已落盘帧）。"""
        assert self._index_fd is not None and self._read_fd is not None
        raw = os.pread(
            self._index_fd, INDEX_RECORD_LEN, (lsn - 1) * INDEX_RECORD_LEN
        )
        if len(raw) < INDEX_RECORD_LEN:
            raise OSError(f"wal.index 缺少 LSN {lsn} 的索引记录")
        offset = int.from_bytes(raw, "big")
        frame = self._read_frame(self._read_fd, offset, self._wal_end)
        if frame is None:
            raise OSError(f"WAL 中 LSN {lsn} 的帧不完整")
        payload, _ = frame
        if payload.get("index") != lsn or payload.get("lsn") != lsn:
            raise OSError(f"WAL 中 LSN {lsn} 的帧编号不一致")
        return LogEntry(
            index=payload["index"],
            term=payload["term"],
            payload=payload["payload"],
            lsn=payload["lsn"],
        )

    def _acquire_index_generation(self, generation: int) -> int:
        """索引损坏时重建一次；并发读者共享同一次重建结果。"""
        with self._lock:
            if self._index_generation == generation:
                self._index_ok = False
                self._rebuild_index_locked()
                self._index_generation += 1
            return self._index_generation

    def _read_entry(self, lsn: int) -> LogEntry:
        """读取单条记录；索引损坏时在锁内重建一次后重试。"""
        generation = self._index_generation
        try:
            return self._read_entry_raw(lsn)
        except OSError:
            pass
        # 索引可能与 WAL 不一致（漏写/被外部改坏）：并发读者只让一个做重建，
        # 已经等过一次的读者直接用重建结果重试。
        self._acquire_index_generation(generation)
        return self._read_entry_raw(lsn)

    def _iter_range(self, start: int, stop: int) -> Iterator[LogEntry]:
        lsn = start
        while lsn <= stop:
            yield self._read_entry(lsn)
            lsn += 1

    def range_snapshot(
        self, start_lsn: int = 1, end_lsn: Optional[int] = None
    ) -> tuple[int, int, int]:
        """冻结一次区间读的边界：返回 (取数时 durable 总数, start, stop)。

        ``total`` 同时用于响应里的 durable_lsn，保证"记录与落盘尾位以取数
        开始时为准"；之后的追加不会进入本次响应。
        """
        with self._lock:
            self._repair_index_locked()
            total = self._count
        start = max(1, start_lsn)
        stop = total if end_lsn is None else min(end_lsn, total)
        return total, start, stop

    def iter_range(self, start: int, stop: int) -> Iterator[LogEntry]:
        """流式读取 [start, stop]；逐条从磁盘定位，不缓存整段历史。"""
        return self._iter_range(start, stop)

    def iter_entries(
        self, start_lsn: int = 1, end_lsn: Optional[int] = None
    ) -> Iterator[LogEntry]:
        """按 LSN 区间流式读取；边界在调用时冻结。"""
        _, start, stop = self.range_snapshot(start_lsn, end_lsn)
        return self._iter_range(start, stop)

    def read_entries(
        self, start_lsn: int = 1, end_lsn: Optional[int] = None
    ) -> list[LogEntry]:
        """兼容旧接口：物化成列表（服务内部不使用，避免大区间占用内存）。"""
        return list(self.iter_entries(start_lsn, end_lsn))

    # ---------------------------------------------------------------- state
    def _load_state(self) -> None:
        if not os.path.exists(self.state_path):
            self._state = PersistedState()
            return
        with open(self.state_path, "rb") as f:
            raw = f.read()
        if not raw:  # 状态文件自身写了一半：回退到初始任期，WAL 仍完整
            self._state = PersistedState()
            return
        data = json.loads(raw.decode("utf-8"))
        self._state = PersistedState(
            current_term=data.get("current_term", 0),
            handoffs=[Handoff(**h) for h in data.get("handoffs", [])],
        )

    def _persist_state_locked(self) -> None:
        data = {
            "current_term": self._state.current_term,
            "handoffs": [asdict(h) for h in self._state.handoffs],
        }
        body = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
        with open(self.tmp_state_path, "wb") as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())
        os.replace(self.tmp_state_path, self.state_path)
        # fsync 目录，保证 rename 落盘
        dir_fd = os.open(self.data_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    @property
    def current_term(self) -> int:
        with self._lock:
            return self._state.current_term

    @property
    def handoffs(self) -> list[Handoff]:
        with self._lock:
            return list(self._state.handoffs)

    def latest_handoff(self) -> Optional[Handoff]:
        with self._lock:
            return self._state.handoffs[-1] if self._state.handoffs else None

    def compare_and_record_handoff(
        self, from_term: int
    ) -> tuple[Optional[Handoff], int, Optional[Handoff]]:
        """原子地校验任期并记录交接。

        返回 ``(handoff, current_term, latest_handoff)``：
          * 任期匹配：``handoff`` 为新交接记录（cutoff 在同一把锁内冻结），
            ``current_term`` 为交接后的新任期；
          * 任期过期：``handoff`` 为 None，``current_term`` 与
            ``latest_handoff`` 是冲突响应需要回带的值。
        两个并发接管不会同时成功。
        """
        with self._lock:
            latest = self._state.handoffs[-1] if self._state.handoffs else None
            if from_term != self._state.current_term:
                return None, self._state.current_term, latest

            self._repair_index_locked()
            new_term = self._state.current_term + 1
            handoff = Handoff(
                term=new_term,
                cutoff_lsn=self._count,
                from_term=from_term,
            )
            self._state.current_term = new_term
            self._state.handoffs.append(handoff)
            self._persist_state_locked()
            return handoff, new_term, latest

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "current_term": self._state.current_term,
                "durable_lsn": self._count,
                "entry_count": self._count,
                "latest_handoff": asdict(self._state.handoffs[-1])
                if self._state.handoffs
                else None,
                "handoff_count": len(self._state.handoffs),
            }
