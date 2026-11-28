"""长日志场景：内存有界、区间读快照语义、慢读不阻塞、旧数据卷兼容。

覆盖需求：
  * 启动恢复 / 服务常驻 / 单次回放的内存都不随 WAL 历史或返回条数增长
    （索引常驻磁盘，进程内只有计数器）；
  * 区间读定位首条记录不额外扫描 WAL 帧（有上限 128 帧的断言）；
  * 区间读的记录与 durable 尾位以取数开始时为准；
  * 接管仍按当次交接截止 LSN 重放，重放期间的追加不会改变本次交接；
  * 客户端慢读时，追加与下一次接管仍能完成；
  * 没有 wal.index 的旧数据卷可直接启动，尾部半帧隔离、续号正确。
"""

import json
import os
import tempfile
import threading
import tracemalloc

from app.storage import MAGIC, WalStore


def _write_wal(path, count, pad=0, term=0):
    """直接按帧格式生成一份 WAL（模拟历史数据卷，无索引）。"""
    with open(path, "wb") as f:
        for i in range(1, count + 1):
            body = json.dumps(
                {"index": i, "term": term, "payload": {"seq": i, "pad": "x" * pad}, "lsn": i},
                ensure_ascii=False,
            ).encode("utf-8")
            f.write(MAGIC + len(body).to_bytes(4, "big") + body)


def _peak(fn):
    tracemalloc.start()
    try:
        fn()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return peak


# ------------------------------------------------------------------ 内存
def test_startup_memory_does_not_grow_with_wal_history(tmp_path):
    small = tmp_path / "small"
    large = tmp_path / "large"
    small.mkdir()
    large.mkdir()
    _write_wal(small / "wal.log", 500)
    _write_wal(large / "wal.log", 40000)
    assert (large / "wal.log").stat().st_size > 10 * (small / "wal.log").stat().st_size

    holders = {}
    small_peak = _peak(lambda: holders.setdefault("s", WalStore(str(small))))
    large_peak = _peak(lambda: holders.setdefault("l", WalStore(str(large))))

    assert holders["s"].durable_index == 500
    assert holders["l"].durable_index == 40000
    # 启动恢复期间不缓存历史条目或整份索引；两条曲线应在同一量级。
    assert large_peak < small_peak + 64 * 1024, (small_peak, large_peak)
    assert large_peak < 256 * 1024
    for store in holders.values():
        store.close()


def test_range_iteration_memory_is_bounded_by_chunk_not_entry_count(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    _write_wal(data / "wal.log", 30000, pad=50)
    store = WalStore(str(data))
    try:
        small_peak = _peak(lambda: sum(1 for _ in store.iter_range(1, 1000)))
        large_peak = _peak(lambda: sum(1 for _ in store.iter_range(1, 30000)))
        assert large_peak < small_peak + 64 * 1024, (small_peak, large_peak)
        assert large_peak < 128 * 1024
    finally:
        store.close()


# ----------------------------------------------------- 定位首条不扫描历史
def test_first_entry_lookup_scans_bounded_frames(tmp_path, monkeypatch):
    data = tmp_path / "data"
    data.mkdir()
    _write_wal(data / "wal.log", 20000)
    store = WalStore(str(data))

    real_read_frame = WalStore._read_frame
    calls = {"n": 0}

    def counting_read_frame(fd, offset, wal_size):
        calls["n"] += 1
        return real_read_frame(fd, offset, wal_size)

    monkeypatch.setattr(WalStore, "_read_frame", staticmethod(counting_read_frame))
    try:
        entries = list(store.iter_range(15000, 15010))
        assert [e.lsn for e in entries] == list(range(15000, 15011))
        # 索引直接定位：每条记录只读自己的帧，不扫描历史，也远低于 128 帧上限。
        assert calls["n"] == 11
    finally:
        store.close()


def test_raw_stream_matches_entries_across_batches_and_window(tmp_path):
    """原始帧流：跨批次/跨窗口边界、超大单帧都逐条正确。"""
    data = tmp_path / "data"
    data.mkdir()
    _write_wal(data / "wal.log", 3, pad=10)
    store = WalStore(str(data))
    try:
        # 造一条超过单窗口上限（1 MiB）的记录，验证大帧走单独读取
        big = store.append_frame(term=0, payload={"seq": 4, "pad": "y" * (1024 * 1024)})
        assert big.lsn == 4
        for i in range(5, 500):
            store.append_frame(term=0, payload={"seq": i})

        total, start, stop = store.range_snapshot(1, None)
        assert (total, start, stop) == (499, 1, 499)

        raw = list(store.iter_range_raw(1, 499))
        assert len(raw) == 499
        decoded = [json.loads(bytes(b)) for b in raw]
        assert [e["lsn"] for e in decoded] == list(range(1, 500))
        assert decoded[3]["payload"]["pad"].startswith("y")
        assert len(decoded[3]["payload"]["pad"]) == 1024 * 1024
        # 与逐条解析结果完全一致
        assert decoded == [
            {"index": e.index, "term": e.term, "payload": e.payload, "lsn": e.lsn}
            for e in store.iter_range(1, 499)
        ]
        # 子区间边界同样精确
        sub = [json.loads(bytes(b))["lsn"] for b in store.iter_range_raw(250, 260)]
        assert sub == list(range(250, 261))
    finally:
        store.close()


# ----------------------------------------------------- 快照 / 冻结语义
def test_range_snapshot_freezes_entries_and_durable_lsn(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    _write_wal(data / "wal.log", 10)
    store = WalStore(str(data))
    try:
        total, start, stop = store.range_snapshot(1, None)
        assert (total, start, stop) == (10, 1, 10)
        # 取数开始后继续追加：不进入本区间读
        store.append_frame(term=0, payload={"seq": 11})
        assert [e.lsn for e in store.iter_range(start, stop)] == list(range(1, 11))
        # 下一次取数才看得到
        total2, _, stop2 = store.range_snapshot(1, None)
        assert (total2, stop2) == (11, 11)
    finally:
        store.close()


def test_takeover_replay_stops_at_frozen_cutoff(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    _write_wal(data / "wal.log", 5)
    store = WalStore(str(data))
    try:
        handoff, _, _ = store.compare_and_record_handoff(from_term=0)
        assert handoff is not None
        cutoff = handoff.cutoff_lsn
        assert cutoff == 5
        # 接管后新任期继续写，不影响本次交接冻结的 cutoff
        store.append_frame(term=handoff.term, payload={"seq": 6})
        assert [e.lsn for e in store.iter_range(1, cutoff)] == [1, 2, 3, 4, 5]
        assert store.latest_handoff().cutoff_lsn == 5
    finally:
        store.close()


def test_concurrent_takeover_only_one_wins(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    store = WalStore(str(data))
    try:
        results = []
        barrier = threading.Barrier(8)

        def racer():
            barrier.wait()
            h, current, _ = store.compare_and_record_handoff(from_term=0)
            results.append(h)

        threads = [threading.Thread(target=racer) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        winners = [h for h in results if h is not None]
        assert len(winners) == 1
        assert store.current_term == 1
    finally:
        store.close()


# ----------------------------------------------------- 服务层快照语义
def test_http_range_snapshot_excludes_later_appends(client):
    """HTTP 区间读：响应的记录和 durable_lsn 都冻结在取数开始时。"""
    main = client._main_module
    for i in range(1, 4):
        assert client.post("/log", json={"term": 0, "payload": {"seq": i}}).status_code == 201

    real_iter = main.store.iter_range_raw

    def iter_with_late_append(start, stop):
        # 模拟"取数开始后、流式输出中"发生的新追加
        main.store.append_frame(term=0, payload={"seq": 99})
        yield from real_iter(start, stop)

    main.store.iter_range_raw = iter_with_late_append  # type: ignore[assignment]
    try:
        r = client.get("/log", params={"from": 1})
    finally:
        main.store.iter_range_raw = real_iter  # type: ignore[assignment]

    assert r.status_code == 200
    body = r.json()
    assert [e["lsn"] for e in body["entries"]] == [1, 2, 3]
    assert body["durable_lsn"] == 3  # 不是 4
    assert main.store.durable_index == 4


def test_http_takeover_replay_excludes_appends_during_stream(client):
    main = client._main_module
    for i in range(1, 4):
        client.post("/log", json={"term": 0, "payload": {"seq": i}})

    real_iter = main.store.iter_range_raw

    def iter_with_late_append(start, stop):
        # 交接已记录、replay 尚未流完时，新任期又追加了一条
        main.store.append_frame(term=1, payload={"seq": 99})
        yield from real_iter(start, stop)

    main.store.iter_range_raw = iter_with_late_append  # type: ignore[assignment]
    try:
        r = client.post("/takeover", json={"term": 0, "candidate": "standby"})
    finally:
        main.store.iter_range_raw = real_iter  # type: ignore[assignment]

    body = r.json()
    assert body["cutoff_lsn"] == 3
    assert [e["lsn"] for e in body["replay"]] == [1, 2, 3]
    assert body["candidate"] == "standby"
    assert main.store.durable_index == 4


def test_slow_client_stream_does_not_block_append_or_takeover(client):
    """流式响应未读完时，追加和下一次接管都能完成。"""
    main = client._main_module
    for i in range(1, 201):
        assert client.post("/log", json={"term": 0, "payload": {"seq": i}}).status_code == 201

    with client.stream("GET", "/log", params={"from": 1}) as resp:
        assert resp.status_code == 200
        chunks = resp.iter_bytes()
        first = next(chunks)
        assert b'"entries":[' in first or first.startswith(b'{"from_lsn"')

        # 慢读：只拿了一部分就停住，同时另一个客户端完成追加与接管
        def append_and_takeover():
            r = client.post("/log", json={"term": 0, "payload": {"seq": 201}})
            assert r.status_code == 201
            t = client.post("/takeover", json={"term": 0, "candidate": "slow-read"})
            assert t.status_code == 200
            assert t.json()["cutoff_lsn"] == 201

        worker = threading.Thread(target=append_and_takeover)
        worker.start()
        worker.join(timeout=10)
        assert not worker.is_alive(), "追加/接管被慢读拖住了"

        # 把剩余流读完，内容仍冻结在取数开始时（200 条，durable_lsn=200）
        rest = b"".join(chunks)
        payload = first + rest
        body = json.loads(payload)
        assert len(body["entries"]) == 200
        assert body["durable_lsn"] == 200

    assert main.store.durable_index == 201


# ----------------------------------------------------- 旧数据卷兼容
def test_legacy_volume_without_index_starts_and_continues(tmp_path):
    data = tmp_path / "legacy"
    data.mkdir()
    _write_wal(data / "wal.log", 25, pad=20)
    # 旧数据卷：没有 wal.index，只有 wal.log（+ 可选 state.json）
    (data / "state.json").write_text(
        json.dumps({"current_term": 2, "handoffs": []}), encoding="utf-8"
    )

    store = WalStore(str(data))
    try:
        assert store.durable_index == 25
        assert store.current_term == 2
        assert (data / "wal.index").stat().st_size == 25 * 8
        entry = store.append_frame(term=2, payload={"seq": 26})
        assert entry.lsn == 26
        assert [e.lsn for e in store.iter_range(1, 26)] == list(range(1, 27))
    finally:
        store.close()

    # 再次启动：索引已在，直接复用，续号仍然是 27
    store2 = WalStore(str(data))
    try:
        assert store2.durable_index == 26
        assert store2.append_frame(term=2, payload={"seq": 27}).lsn == 27
    finally:
        store2.close()


def test_legacy_volume_half_frame_isolated_and_continues(tmp_path):
    data = tmp_path / "legacy"
    data.mkdir()
    _write_wal(data / "wal.log", 7)
    with open(data / "wal.log", "ab") as f:
        f.write(MAGIC + (40).to_bytes(4, "big") + b'{"index":8,"term":0,"payl')

    store = WalStore(str(data))
    try:
        assert store.durable_index == 7
        # 尾部半帧被隔离到 tear 文件，主 WAL 截到最后一条完整记录
        assert (data / "wal.log.tear").read_bytes().startswith(MAGIC)
        assert (data / "wal.log").stat().st_size == _wal_size_of(7)
        assert store.append_frame(term=0, payload={"seq": 8}).lsn == 8
    finally:
        store.close()

    # 重启后仍只有完整帧，且从最后一条完整记录续号
    store2 = WalStore(str(data))
    try:
        assert store2.durable_index == 8
        assert [e.lsn for e in store2.iter_range(1, 8)] == list(range(1, 9))
        assert store2.append_frame(term=0, payload={"seq": 9}).lsn == 9
    finally:
        store2.close()


def test_index_lag_after_crash_is_repaired(tmp_path):
    """WAL 帧已 fsync、索引还落后一截（模拟崩溃）：启动时只补尾部。"""
    data = tmp_path / "data"
    data.mkdir()
    _write_wal(data / "wal.log", 30)
    store = WalStore(str(data))
    store.close()

    # 把索引截短到 20 条，模拟崩溃前索引尚未写完
    idx = data / "wal.index"
    idx.write_bytes(idx.read_bytes()[: 20 * 8])

    store2 = WalStore(str(data))
    try:
        assert store2.durable_index == 30
        assert [e.lsn for e in store2.iter_range(21, 30)] == list(range(21, 31))
        assert store2.append_frame(term=0, payload={"seq": 31}).lsn == 31
    finally:
        store2.close()


def test_corrupt_index_is_rebuilt(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    _write_wal(data / "wal.log", 12)
    store = WalStore(str(data))
    store.close()

    (data / "wal.index").write_bytes(b"\xff" * (12 * 8))

    store2 = WalStore(str(data))
    try:
        assert store2.durable_index == 12
        assert [e.lsn for e in store2.iter_range(1, 12)] == list(range(1, 13))
        assert store2.append_frame(term=0, payload={"seq": 13}).lsn == 13
    finally:
        store2.close()


def test_index_corruption_at_runtime_self_heals(tmp_path):
    """进程运行中索引被改坏：读路径在锁内重建一次后继续服务。"""
    data = tmp_path / "data"
    data.mkdir()
    store = WalStore(str(data))
    try:
        for i in range(1, 6):
            store.append_frame(term=0, payload={"seq": i})
        with open(data / "wal.index", "r+b") as f:
            f.write(b"\x00" * (5 * 8))
        # 偏移全部指向 0：会读到 LSN 1 的帧，编号校验失败 -> 触发重建
        assert [e.lsn for e in store.iter_range(1, 5)] == [1, 2, 3, 4, 5]
        assert store.append_frame(term=0, payload={"seq": 6}).lsn == 6
    finally:
        store.close()


def _wal_size_of(count, pad=0):
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "wal.log")
        _write_wal(path, count, pad=pad)
        return os.path.getsize(path)
