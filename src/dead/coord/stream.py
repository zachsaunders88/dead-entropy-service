"""Keyed HMAC-SHA256 stream, same on every platform"""

import hashlib
import hmac


class KeyedStream:
    """Deterministic words from HMAC-SHA256(key, domain | counter)."""

    def __init__(self, key: str, domain: bytes):
        self._key = key.encode()       # keys are hex strings; any string works
        self._domain = domain
        self._block = 0
        self._buf = b""

    def word64(self) -> int:
        if len(self._buf) < 8:
            self._buf += hmac.new(self._key, self._domain + self._block.to_bytes(8, "big"),
                                  hashlib.sha256).digest()
            self._block += 1
        w, self._buf = self._buf[:8], self._buf[8:]
        return int.from_bytes(w, "big")

    def randbelow(self, n: int) -> int:
        if n < 1:
            raise ValueError("n must be positive")
        limit = (1 << 64) - (1 << 64) % n      # rejection sampling, no modulo bias
        while True:
            w = self.word64()
            if w < limit:
                return w % n

    def uniform(self) -> float:
        return (self.word64() >> 11) / (1 << 53)
