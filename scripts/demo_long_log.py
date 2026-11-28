#!/usr/bin/env python3
"""长日志补拉 + 接管演练（配合 demo.sh / docker compose 使用）。

流程：
  1. 以当前任期追加 N 条记录（默认 3000 条、每条 1 KiB），造出"积压的 WAL"；
  2. 备库开始 GET /log?from=1 的流式补拉，只读开头几 KB 就暂停（慢客户端）；
  3. 慢读期间，主库继续追加、备库按当前任期发起接管 —— 两者都必须成功；
  4. 慢客户端读完剩余响应：记录数 / durable_lsn 仍等于"开始读时"的值，
     接管响应里的 replay 也只到当次交接的 cutoff；
  5. 追加新任期记录，验证 LSN 续号与区间读（from/to）不受历史长度影响。

用法：
  python3 scripts/demo_long_log.py [--base http://localhost:8000]
                                   [--entries 3000] [--payload-size 1024]
"""

from __future__ import annotations

import argparse
import http.client
import json
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--base", default="http://localhost:8000")
    p.add_argument("--entries", type=int, default=3000, help="预置日志条数")
    p.add_argument("--payload-size", type=int, default=1024, help="每条 payload 填充字节")
    p.add_argument("--read-prefix", type=int, default=4096, help="慢读先读多少字节再暂停")
    return p.parse_args()


def call(base: str, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        base + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        return exc.code, json.loads(raw) if raw else {}


def append(base: str, term: int, payload: dict) -> dict:
    status, body = call(base, "POST", "/log", {"term": term, "payload": payload})
    if status != 201:
        raise RuntimeError(f"append failed: HTTP {status} {body}")
    return body["entry"]


def main() -> int:
    args = parse_args()
    base = args.base.rstrip("/")
    parsed = urlparse(base)
    host = parsed.hostname or "localhost"
    port = parsed.port or 80

    _, state = call(base, "GET", "/state")
    term = state["current_term"]
    before = state["durable_lsn"]
    print(f"[1] 当前任期 term={term}，已有 durable_lsn={before}")
    print(f"    追加 {args.entries} 条（payload≈{args.payload_size}B），模拟积压 WAL ...")

    pad = "x" * args.payload_size
    t0 = time.monotonic()
    for i in range(1, args.entries + 1):
        append(base, term, {"seq": i, "pad": pad})
        if i % 500 == 0:
            print(f"    已追加 {i}/{args.entries}")
    elapsed = time.monotonic() - t0
    total = before + args.entries
    print(f"    完成：{args.entries} 条 / {elapsed:.2f}s，durable_lsn 应为 {total}")
    _, state = call(base, "GET", "/state")
    assert state["durable_lsn"] == total, state

    # ---------------------------------------------------------------- 慢读
    print(f"[2] 慢客户端开始补拉 GET /log?from=1，先读 {args.read_prefix}B 后暂停 ...")
    conn = http.client.HTTPConnection(host, port, timeout=120)
    conn.request("GET", "/log?from=1")
    resp = conn.getresponse()
    assert resp.status == 200, resp.status
    first = resp.read(args.read_prefix)
    print(f"    已读 {len(first)}B，保持连接不读（形成背压）")

    try:
        print("[3] 慢读期间继续追加一条并立即接管 ...")
        t1 = time.monotonic()
        entry = append(base, term, {"seq": args.entries + 1, "pad": pad})
        append_elapsed = time.monotonic() - t1
        status, takeover = call(base, "POST", "/takeover", {"term": term, "candidate": "demo-long-log"})
        assert status == 200, (status, takeover)
        takeover_elapsed = time.monotonic() - t1
        print(f"    追加成功：lsn={entry['lsn']}（{append_elapsed * 1000:.0f}ms），未被慢读阻塞")
        print(
            f"    接管成功：new_term={takeover['new_term']} cutoff_lsn={takeover['cutoff_lsn']} "
            f"replay={len(takeover['replay'])} 条（{takeover_elapsed * 1000:.0f}ms）"
        )
        # 交接发生在慢读期间追加的那条之后，cutoff 应恰好是 total + 1
        assert takeover["cutoff_lsn"] == total + 1, takeover["cutoff_lsn"]
        assert len(takeover["replay"]) == total + 1, len(takeover["replay"])
        new_term = takeover["new_term"]
    finally:
        rest = resp.read()
        conn.close()

    # ------------------------------------------------------- 校验快照语义
    print("[4] 慢客户端读完剩余响应，校验区间读快照 ...")
    body = json.loads(first + rest)
    print(
        f"    返回 {len(body['entries'])} 条，durable_lsn={body['durable_lsn']} "
        f"（响应约 {(len(first) + len(rest)) / 1024 / 1024:.2f} MiB）"
    )
    assert len(body["entries"]) == total, (len(body["entries"]), total)
    assert body["durable_lsn"] == total, body["durable_lsn"]
    assert body["entries"][-1]["lsn"] == total

    print("[5] 新任期继续写 + 旧区间/短区间读取 ...")
    appended = append(base, new_term, {"seq": args.entries + 2, "pad": pad})
    assert appended["lsn"] == total + 2, appended
    lo = max(1, total - 2)
    status, window = call(base, "GET", f"/log?from={lo}&to={total + 1}")
    assert status == 200, status
    print(
        f"    GET /log?from={lo}&to={total + 1} -> "
        f"{len(window['entries'])} 条，durable_lsn={window['durable_lsn']}"
    )
    assert [e["lsn"] for e in window["entries"]] == list(range(lo, total + 2))
    assert window["durable_lsn"] == total + 2

    _, latest = call(base, "GET", "/handoff/latest")
    print(f"    /handoff/latest -> {latest['latest_handoff']}")
    print("\n长日志补拉与接管演练通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
