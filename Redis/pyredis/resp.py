class RespError(Exception):
    pass

def serialize(value) -> bytes:
    if value is None:
        return b"$-1\r\n"
    if isinstance(value, RespError):
        return f"-{value}\r\n".encode()
    if isinstance(value, int):
        return f":{value}\r\n".encode()
    if isinstance(value, bytes):
        return f"${len(value)}\r\n".encode() + value + b"\r\n"
    if isinstance(value, str):
        return f"+{value}\r\n".encode()
    if isinstance(value, list):
        out = f"*{len(value)}\r\n".encode()
        for item in value:
            out += serialize(item)
        return out
    raise TypeError(f"Unsupported type: {type(value)}")

def parse_message(buf: bytearray):
    """Returns (parsed_value, bytes_consumed) or (None, 0) if incomplete."""
    if not buf:
        return None, 0

    prefix = chr(buf[0])
    line_end = buf.find(b"\r\n")
    if line_end == -1:
        return None, 0

    header = buf[1:line_end].decode("utf-8")
    offset = line_end + 2

    if prefix == "+":
        return header, offset
    if prefix == "-":
        return RespError(header), offset
    if prefix == ":":
        return int(header), offset
    if prefix == "$":
        length = int(header)
        if length == -1:
            return None, offset
        total = offset + length + 2
        if len(buf) < total:
            return None, 0
        return bytes(buf[offset : offset + length]), total
    if prefix == "*":
        count = int(header)
        if count == -1:
            return None, offset
        items = []
        curr = offset
        for _ in range(count):
            sub_buf = buf[curr:]
            item, consumed = parse_message(sub_buf)
            if consumed == 0:
                return None, 0
            items.append(item)
            curr += consumed
        return items, curr

    raise RespError(f"Unknown RESP prefix: {prefix}")
