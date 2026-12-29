import random
import time
from collections import OrderedDict
from resp import RespError


class DataStore:
    def __init__(self, max_keys: int = 10_000):
        self.max_keys = max_keys
        self.data: OrderedDict[bytes, bytes] = OrderedDict()
        self.expires: dict[bytes, float] = {}  # key -> monotonic deadline

    def _is_expired(self, key: bytes) -> bool:
        deadline = self.expires.get(key)
        if deadline is not None and time.monotonic() >= deadline:
            self._delete_key(key)
            return True
        return False

    def _delete_key(self, key: bytes) -> bool:
        existed = key in self.data
        self.data.pop(key, None)
        self.expires.pop(key, None)
        return existed

    def _evict_if_needed(self):
        while len(self.data) >= self.max_keys:
            oldest_key, _ = self.data.popitem(last=False)
            self.expires.pop(oldest_key, None)

    def active_expire_cycle(self, sample_size: int = 20) -> int:
        """Probabilistic background expiration mirroring Redis's active expiry."""
        total_deleted = 0
        while self.expires:
            keys_with_ttl = list(self.expires.keys())
            sample = random.sample(keys_with_ttl, min(sample_size, len(keys_with_ttl)))
            deleted_in_pass = sum(1 for k in sample if self._is_expired(k))
            total_deleted += deleted_in_pass

            # Keep sweeping only if >25% of sampled keys were expired
            if deleted_in_pass <= len(sample) * 0.25:
                break
        return total_deleted

    def set(
        self,
        key: bytes,
        value: bytes,
        ex: int | None = None,
        px: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> str | None:
        self._is_expired(key)
        exists = key in self.data

        if nx and exists:
            return None
        if xx and not exists:
            return None

        if not exists:
            self._evict_if_needed()

        self.data[key] = value
        self.data.move_to_end(key)

        if ex is not None:
            self.expires[key] = time.monotonic() + ex
        elif px is not None:
            self.expires[key] = time.monotonic() + (px / 1000.0)
        else:
            self.expires.pop(key, None)

        return "OK"

    def get(self, key: bytes) -> bytes | None:
        if self._is_expired(key) or key not in self.data:
            return None
        self.data.move_to_end(key)  # Mark as recently used for LRU
        return self.data[key]

    def delete(self, *keys: bytes) -> int:
        count = 0
        for key in keys:
            self._is_expired(key)
            if self._delete_key(key):
                count += 1
        return count

    def exists(self, *keys: bytes) -> int:
        return sum(1 for k in keys if not self._is_expired(k) and k in self.data)

    def expire(self, key: bytes, seconds: int) -> int:
        if self._is_expired(key) or key not in self.data:
            return 0
        if seconds <= 0:
            self._delete_key(key)
            return 1
        self.expires[key] = time.monotonic() + seconds
        return 1

    def ttl(self, key: bytes) -> int:
        if self._is_expired(key) or key not in self.data:
            return -2  # Redis standard: -2 if key does not exist
        deadline = self.expires.get(key)
        if deadline is None:
            return -1  # Redis standard: -1 if key exists with no TTL
        return max(0, int(deadline - time.monotonic()))

    def dbsize(self) -> int:
        # Clean expired keys before reporting accurate count
        for k in list(self.expires.keys()):
            self._is_expired(k)
        return len(self.data)
