import asyncio
import statistics
import time

HOST = "127.0.0.1"
PORT = 6379
TOTAL_OPS = 10_000
PIPELINE_BATCH = 50


def encode_cmd(*args: str) -> bytes:
    parts = [f"*{len(args)}\r\n".encode()]
    for arg in args:
        encoded = arg.encode()
        parts.append(f"${len(encoded)}\r\n".encode() + encoded + b"\r\n")
    return b"".join(parts)


async def bench_sequential(op: str) -> tuple[float, float, float]:
    reader, writer = await asyncio.open_connection(HOST, PORT)
    latencies_ms = []

    start_total = time.perf_counter()
    for i in range(TOTAL_OPS):
        payload = (
            encode_cmd("SET", f"bench:{i}", f"val:{i}")
            if op == "SET"
            else encode_cmd("GET", f"bench:{i}")
        )
        t0 = time.perf_counter()
        writer.write(payload)
        await writer.drain()
        line = await reader.readline()
        if line.startswith(b"$") and line != b"$-1\r\n":
            length = int(line[1:].strip())
            await reader.readexactly(length + 2)
        latencies_ms.append((time.perf_counter() - t0) * 1000)

    elapsed = time.perf_counter() - start_total
    writer.close()
    await writer.wait_closed()

    latencies_ms.sort()
    ops_sec = TOTAL_OPS / elapsed
    p50 = statistics.median(latencies_ms)
    p99 = latencies_ms[int(TOTAL_OPS * 0.99)]
    return ops_sec, p50, p99


async def bench_pipelined(op: str) -> float:
    reader, writer = await asyncio.open_connection(HOST, PORT)
    batches = TOTAL_OPS // PIPELINE_BATCH

    start_total = time.perf_counter()
    for b in range(batches):
        cmds = [
            encode_cmd("SET", f"pipe:{b}:{i}", f"val:{i}")
            if op == "SET"
            else encode_cmd("GET", f"pipe:{b}:{i}")
            for i in range(PIPELINE_BATCH)
        ]
        writer.write(b"".join(cmds))
        await writer.drain()
        for _ in range(PIPELINE_BATCH):
            line = await reader.readline()
            if line.startswith(b"$") and line != b"$-1\r\n":
                length = int(line[1:].strip())
                await reader.readexactly(length + 2)

    elapsed = time.perf_counter() - start_total
    writer.close()
    await writer.wait_closed()
    return (batches * PIPELINE_BATCH) / elapsed


async def main() -> None:
    print(f"Benchmarking PyRedis at {HOST}:{PORT} ({TOTAL_OPS:,} ops)...\n")
    for op in ("SET", "GET"):
        ops_sec, p50, p99 = await bench_sequential(op)
        pipe_ops_sec = await bench_pipelined(op)
        print(
            f"{op} (Sequential) : {ops_sec:,.0f} ops/sec | "
            f"p50: {p50:.3f} ms | p99: {p99:.3f} ms"
        )
        print(
            f"{op} (Pipeline {PIPELINE_BATCH}): {pipe_ops_sec:,.0f} ops/sec\n"
        )


if __name__ == "__main__":
    asyncio.run(main())
