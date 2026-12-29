class RESPError(Exception):
    """Custom exception raised on malformed RESP protocol or invalid lengths/prefixes."""
    pass


class RESPParser:
    """Incremental RESP stream parser supporting RESP arrays, bulk strings, and inline commands."""

    def __init__(self):
        self._buffer = bytearray()

    def feed(self, data: bytes) -> None:
        """Feed incoming bytes into the internal buffer."""
        self._buffer.extend(data)

    def get_command(self) -> list[str] | None:
        """
        Attempt to parse the next complete command from the buffer.
        Returns a list of strings representing the command and its arguments,
        or None if not enough data is available yet.
        """
        if not self._buffer:
            return None

        # Check whether this is an inline command or a RESP protocol frame (* or others)
        # Inline commands do not start with '*', '+', '-', ':', '$' or maybe they are just plain text lines ending with \r\n or \n.
        # But wait, standard Redis inline commands are space-separated words terminated by \r\n (e.g. "PING\r\n" or "SET a b\r\n").
        # If the first byte is not one of the standard RESP type indicators (*, +, -, :, $), we treat it as an inline command.
        first_byte = self._buffer[0]
        
        # Look for line termination \r\n or \n for inline command check
        # Let's find the first CRLF or LF in the buffer
        crlf_idx = self._buffer.find(b"\r\n")
        lf_idx = self._buffer.find(b"\n")

        # Determine if it's an inline command
        is_inline = False
        if first_byte not in (ord(b'*'), ord(b'+'), ord(b'-'), ord(b':'), ord(b'$')):
            is_inline = True

        if is_inline:
            if crlf_idx != -1:
                line = self._buffer[:crlf_idx]
                del self._buffer[:crlf_idx + 2]
                return self._parse_inline_line(line)
            elif lf_idx != -1:
                # Support plain \n just in case
                line = self._buffer[:lf_idx]
                del self._buffer[:lf_idx + 1]
                return self._parse_inline_line(line)
            else:
                return None

        # Otherwise, parse RESP protocol frames (primarily arrays starting with '*')
        # Or bulk strings if sent standalone, but Redis client commands are usually arrays or inline.
        # Let's implement robust parsing for RESP Arrays (*<count>\r\n...) and Bulk Strings.
        try:
            cmd, consumed = self._parse_frame(self._buffer, 0)
            if cmd is not None:
                del self._buffer[:consumed]
                return cmd
            return None
        except RESPError:
            raise
        except Exception as e:
            raise RESPError(f"Malformed RESP protocol: {e}") from e

    def _parse_inline_line(self, line_bytes: bytes) -> list[str]:
        text = line_bytes.decode("utf-8", errors="replace").strip()
        if not text:
            return []
        # Split by whitespace for inline commands
        return text.split()

    def _parse_frame(self, buf: bytearray, offset: int) -> tuple[list[str] | str | int | None, int]:
        """
        Parses a single RESP frame starting at offset in buf.
        Returns (parsed_value, bytes_consumed) or (None, 0) if incomplete.
        """
        if offset >= len(buf):
            return None, 0

        marker = buf[offset]
        
        # Find next CRLF from offset
        crlf_pos = buf.find(b"\r\n", offset)
        if crlf_pos == -1:
            return None, 0

        line = buf[offset + 1:crlf_pos]
        consumed = (crlf_pos + 2) - offset

        if marker == ord(b'*'):
            # Array
            try:
                count = int(line.decode("utf-8"))
            except ValueError as e:
                raise RESPError(f"Invalid array length: {line!r}") from e

            if count == -1:
                return None, consumed # Null array, though usually commands are arrays of bulk strings
            if count < -1:
                raise RESPError(f"Invalid array length: {count}")

            elements = []
            curr_offset = offset + consumed
            for _ in range(count):
                if curr_offset >= len(buf):
                    return None, 0
                # Parse child frame (typically bulk string)
                elem, el_consumed = self._parse_frame(buf, curr_offset)
                if elem is None:
                    return None, 0
                elements.append(elem)
                curr_offset += el_consumed
            
            return elements, curr_offset - offset

        elif marker == ord(b'$'):
            # Bulk string
            try:
                length = int(line.decode("utf-8"))
            except ValueError as e:
                raise RESPError(f"Invalid bulk string length: {line!r}") from e

            if length == -1:
                return None, consumed # Or handle null bulk string as None

            if length < -1:
                raise RESPError(f"Invalid bulk string length: {length}")

            # Data + \r\n
            data_end = curr_offset = offset + consumed + length
            if len(buf) < data_end + 2:
                return None, 0 # Not enough data for string + \r\n

            if buf[data_end:data_end + 2] != b"\r\n":
                raise RESPError("Missing CRLF at end of bulk string")

            val_bytes = bytes(buf[offset + consumed:data_end])
            try:
                val_str = val_bytes.decode("utf-8")
            except UnicodeDecodeError:
                val_str = val_bytes # keep as bytes or decode with replace? Usually str in python redis commands. Let's decode utf-8.
            
            total_consumed = (offset + consumed + length + 2) - offset
            return val_str, total_consumed

        elif marker == ord(b'+'):
            # Simple string
            return line.decode("utf-8", errors="replace"), consumed

        elif marker == ord(b'-'):
            # Error
            return line.decode("utf-8", errors="replace"), consumed

        elif marker == ord(b':'):
            # Integer
            try:
                return int(line.decode("utf-8")), consumed
            except ValueError as e:
                raise RESPError(f"Invalid integer: {line!r}") from e

        else:
            raise RESPError(f"Unknown RESP protocol prefix byte: {chr(marker)!r}")


# Serializer functions

def encode_simple_string(val: str) -> bytes:
    """Encode a simple string (+val\\r\\n)."""
    if "\r" in val or "\n" in val:
        raise ValueError("Simple strings cannot contain CR or LF")
    return f"+{val}\r\n".encode("utf-8")


def encode_error(msg: str) -> bytes:
    """encode an error message (-ERR msg\\r\\n)."""
    if "\r" in msg or "\n" in msg:
        raise ValueError("Error messages cannot contain CR or LF")
    return f"-ERR {msg}\r\n".encode("utf-8")


def encode_integer(val: int) -> bytes:
    """Encode an integer (:val\\r\\n)."""
    return f":{val}\r\n".encode("utf-8")


def encode_bulk_string(val: str | bytes | None) -> bytes:
    """Encode a bulk string ($-1\\r\\n if None, else $len\\r\\nval\\r\\n)."""
    if val is None:
        return b"$-1\r\n"
    if isinstance(val, str):
        b_val = val.encode("utf-8")
    elif isinstance(val, bytes):
        b_val = val
    else:
        b_val = str(val).encode("utf-8")
    return f"${len(b_val)}\r\n".encode("utf-8") + b_val + b"\r\n"


def encode_array(items: list | None) -> bytes:
    """Encode an array recursively (*count\\r\\nitems...)."""
    if items is None:
        return b"*-1\r\n"
    if not isinstance(items, (list, tuple)):
        raise TypeError("Array items must be a list or tuple")
    
    parts = [f"*{len(items)}\r\n".encode("utf-8")]
    for item in items:
        if item is None:
            parts.append(b"$-1\r\n")
        elif isinstance(item, str):
            parts.append(encode_bulk_string(item))
        elif isinstance(item, bytes):
            parts.append(encode_bulk_string(item))
        elif isinstance(item, int):
            parts.append(encode_integer(item))
        elif isinstance(item, list | tuple):
            parts.append(encode_array(item))
        else:
            parts.append(encode_bulk_string(str(item)))
    return b"".join(parts)


class RESPSerializer:
    """Class wrapper for RESP serializer functions."""
    @staticmethod
    def encode_simple_string(val: str) -> bytes:
        return encode_simple_string(val)

    @staticmethod
    def encode_error(msg: str) -> bytes:
        return encode_error(msg)

    @staticmethod
    def encode_integer(val: int) -> bytes:
        return encode_integer(val)

    @staticmethod
    def encode_bulk_string(val: str | bytes | None) -> bytes:
        return encode_bulk_string(val)

    @staticmethod
    def encode_array(items: list) -> bytes:
        return encode_array(items)
