#!/usr/bin/env python3
"""Lightweight multi-process asyncio HTTP/1.1 keep-alive load generator."""

import argparse
import asyncio
import multiprocessing as mp
import os
import signal
import time
from urllib.parse import urlparse


def parse_duration(val: str) -> float:
    val = val.strip().lower()
    if val.endswith("h"):
        return float(val[:-1]) * 3600.0
    if val.endswith("m"):
        return float(val[:-1]) * 60.0
    if val.endswith("s"):
        return float(val[:-1])
    return float(val)


async def conn_worker(
    host: str,
    port: int,
    payload: bytes,
    timeout: float,
    end_time: float,
    counters: list[int],
) -> None:
    # counters[0] = ok, counters[1] = err
    while time.monotonic() < end_time:
        writer = None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port),
                timeout=timeout,
            )
            while time.monotonic() < end_time:
                writer.write(payload)
                await asyncio.wait_for(writer.drain(), timeout=timeout)
                header = await asyncio.wait_for(
                    reader.readuntil(b"\r\n\r\n"),
                    timeout=timeout,
                )
                if b" 204 " in header or b" 200 " in header:
                    counters[0] += 1
                else:
                    counters[1] += 1
        except Exception:
            counters[1] += 1
            await asyncio.sleep(0.05)
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass


async def run_loop(
    host: str,
    port: int,
    payload: bytes,
    conns: int,
    duration: float,
    timeout: float,
    shared_ok: mp.Value,
    shared_err: mp.Value,
) -> None:
    end_time = time.monotonic() + duration
    counters = [0, 0]

    async def flush_stats() -> None:
        last_ok = 0
        last_err = 0
        while time.monotonic() < end_time:
            await asyncio.sleep(0.5)
            cur_ok, cur_err = counters[0], counters[1]
            d_ok = cur_ok - last_ok
            d_err = cur_err - last_err
            if d_ok:
                with shared_ok.get_lock():
                    shared_ok.value += d_ok
                last_ok = cur_ok
            if d_err:
                with shared_err.get_lock():
                    shared_err.value += d_err
                last_err = cur_err

    tasks = [
        asyncio.create_task(
            conn_worker(host, port, payload, timeout, end_time, counters)
        )
        for _ in range(conns)
    ]
    reporter = asyncio.create_task(flush_stats())
    await asyncio.gather(*tasks, return_exceptions=True)
    reporter.cancel()


def worker_process(
    host: str,
    port: int,
    payload: bytes,
    conns: int,
    duration: float,
    timeout: float,
    shared_ok: mp.Value,
    shared_err: mp.Value,
) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        asyncio.run(
            run_loop(
                host, port, payload, conns, duration, timeout, shared_ok, shared_err
            )
        )
    except KeyboardInterrupt:
        pass


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Lightweight Python HTTP/1.1 keep-alive load tester"
    )
    parser.add_argument("url", help="Target URL, e.g. http://35.216.124.226/")
    parser.add_argument("-t", "--threads", type=int, default=os.cpu_count() or 4, help="Worker processes")
    parser.add_argument("-c", "--conns", type=int, default=1000, help="Total concurrent connections")
    parser.add_argument("-d", "--duration", default="3h", help="Duration (e.g. 30s, 5m, 3h)")
    parser.add_argument("--timeout", default="10s", help="Socket timeout (e.g. 10s)")
    parser.add_argument("-A", "--ua", default="AzestKingscrown", help="User-Agent header")
    args = parser.parse_args()

    parsed = urlparse(args.url)
    if parsed.scheme != "http" or not parsed.hostname:
        raise SystemExit("Only http:// URLs with a valid host are supported.")

    host = parsed.hostname
    port = parsed.port or 80
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    duration = parse_duration(args.duration)
    timeout = parse_duration(args.timeout)

    payload = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}\r\n"
        f"User-Agent: {args.ua}\r\n"
        f"Connection: keep-alive\r\n\r\n"
    ).encode("ascii")

    workers = max(1, args.threads)
    per_worker = max(1, args.conns // workers)
    shared_ok = mp.Value("Q", 0)
    shared_err = mp.Value("Q", 0)

    procs = [
        mp.Process(
            target=worker_process,
            args=(host, port, payload, per_worker, duration, timeout, shared_ok, shared_err),
        )
        for _ in range(workers)
    ]
    for p in procs:
        p.start()

    start = time.monotonic()
    prev_ok = 0
    try:
        while any(p.is_alive() for p in procs):
            time.sleep(1.0)
            cur_ok = shared_ok.value
            cur_err = shared_err.value
            rps = cur_ok - prev_ok
            prev_ok = cur_ok
            elapsed = int(time.monotonic() - start)
            print(
                f"[{elapsed:>5}s] total={cur_ok:,} | rps={rps:,}/s | err={cur_err:,}",
                flush=True,
            )
    except KeyboardInterrupt:
        print("\nStopping...", flush=True)
    finally:
        for p in procs:
            if p.is_alive():
                p.terminate()
        for p in procs:
            p.join(timeout=2)


if __name__ == "__main__":
    main()
