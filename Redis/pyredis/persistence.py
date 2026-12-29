import os
import time
from resp import parse_message, serialize


class AOFManager:
    def __init__(self, filepath: str = "appendonly.aof", fsync_policy: str = "everysec"):
        self.filepath = filepath
        self.fsync_policy = fsync_policy  # "always", "everysec", or "no"
        self.file = open(self.filepath, "ab", buffering=0)
        self._dirty = False

    def log_command(self, args: list[bytes]):
        """Append a mutating command in RESP wire format."""
        raw = serialize(args)
        self.file.write(raw)
        self._dirty = True
        if self.fsync_policy == "always":
            os.fsync(self.file.fileno())
            self._dirty = False

    def flush_if_dirty(self):
        """Called every 1s by background task when fsync_policy == 'everysec'."""
        if self._dirty:
            os.fsync(self.file.fileno())
            self._dirty = False

    def replay(self, execute_fn) -> int:
        """Replay existing AOF commands on startup to restore state."""
        if not os.path.exists(self.filepath):
            return 0

        with open(self.filepath, "rb") as f:
            buf = bytearray(f.read())

        replayed = 0
        while buf:
            msg, consumed = parse_message(buf)
            if consumed == 0:
                print("Warning: truncated trailing entry in AOF ignored.")
                break
            del buf[:consumed]
            if isinstance(msg, list):
                execute_fn(msg, replaying=True)
                replayed += 1
        return replayed

    def rewrite(self, store) -> str:
        """Compact AOF by writing only current live keys and remaining TTLs."""
        tmp_path = f"{self.filepath}.tmp"
        now_mono = time.monotonic()
        now_wall_ms = int(time.time() * 1000)

        with open(tmp_path, "wb") as tmp:
            for key in list(store.data.keys()):
                if store._is_expired(key):
                    continue
                val = store.data[key]
                tmp.write(serialize([b"SET", key, val]))

                deadline = store.expires.get(key)
                if deadline is not None:
                    remaining_ms = int((deadline - now_mono) * 1000)
                    if remaining_ms > 0:
                        expire_at_ms = str(now_wall_ms + remaining_ms).encode("utf-8")
                        tmp.write(serialize([b"PEXPIREAT", key, expire_at_ms]))
            tmp.flush()
            os.fsync(tmp.fileno())

        self.file.close()
        os.replace(tmp_path, self.filepath)  # Atomic rename on POSIX/macOS
        self.file = open(self.filepath, "ab", buffering=0)
        self._dirty = False
        return "Background append only file rewriting finished"

    def close(self):
        self.flush_if_dirty()
        self.file.close()
