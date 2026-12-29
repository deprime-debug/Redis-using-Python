import asyncio
from resp import parse_message, serialize, RespError
from store import DataStore

store = DataStore(max_keys=10_000)


def parse_set_options(options: list[bytes]):
    ex = px = None
    nx = xx = False
    i = 0
    while i < len(options):
        flag = options[i].decode("utf-8").upper()
        if flag == "EX" and i + 1 < len(options):
            ex = int(options[i + 1])
            if ex <= 0:
                raise RespError("ERR invalid expire time in 'set' command")
            i += 2
        elif flag == "PX" and i + 1 < len(options):
            px = int(options[i + 1])
            if px <= 0:
                raise RespError("ERR invalid expire time in 'set' command")
            i += 2
        elif flag == "NX":
            nx = True
            i += 1
        elif flag == "XX":
            xx = True
            i += 1
        else:
            raise RespError("ERR syntax error")
    if nx and xx:
        raise RespError("ERR XX and NX options at the same time are not compatible")
    return ex, px, nx, xx


def execute_command(args: list[bytes]):
    if not args:
        return RespError("ERR empty command")
    cmd = args[0].decode("utf-8").upper()

    try:
        if cmd == "PING":
            return args[1] if len(args) > 1 else "PONG"
        if cmd == "ECHO":
            if len(args) != 2:
                return RespError("ERR wrong number of arguments for 'echo' command")
            return args[1]
        if cmd == "COMMAND":
            return []
        if cmd == "SET":
            if len(args) < 3:
                return RespError("ERR wrong number of arguments for 'set' command")
            ex, px, nx, xx = parse_set_options(args[3:])
            return store.set(args[1], args[2], ex=ex, px=px, nx=nx, xx=xx)
        if cmd == "GET":
            if len(args) != 2:
                return RespError("ERR wrong number of arguments for 'get' command")
            return store.get(args[1])
        if cmd == "DEL":
            if len(args) < 2:
                return RespError("ERR wrong number of arguments for 'del' command")
            return store.delete(*args[1:])
        if cmd == "EXISTS":
            if len(args) < 2:
                return RespError("ERR wrong number of arguments for 'exists' command")
            return store.exists(*args[1:])
        if cmd == "EXPIRE":
            if len(args) != 3:
                return RespError("ERR wrong number of arguments for 'expire' command")
            return store.expire(args[1], int(args[2]))
        if cmd == "TTL":
            if len(args) != 2:
                return RespError("ERR wrong number of arguments for 'ttl' command")
            return store.ttl(args[1])
        if cmd == "DBSIZE":
            return store.dbsize()
    except ValueError:
        return RespError("ERR value is not an integer or out of range")
    except RespError as e:
        return e

    return RespError(f"ERR unknown command '{cmd}'")


async def background_expiration_task():
    while True:
        await asyncio.sleep(0.1)  # 100ms interval (10 Hz)
        store.active_expire_cycle()


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    buf = bytearray()
    try:
        while True:
            data = await reader.read(4096)
            if not data:
                break
            buf.extend(data)
            while True:
                msg, consumed = parse_message(buf)
                if consumed == 0:
                    break
                del buf[:consumed]
                if isinstance(msg, list):
                    response = execute_command(msg)
                else:
                    response = RespError("ERR protocol error: expected array")
                writer.write(serialize(response))
            await writer.drain()
    except ConnectionResetError:
        pass
    finally:
        writer.close()
        await writer.wait_closed()


async def main():
    asyncio.create_task(background_expiration_task())
    server = await asyncio.start_server(handle_client, "127.0.0.1", 6379)
    print("py-redis listening on 127.0.0.1:6379")
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
