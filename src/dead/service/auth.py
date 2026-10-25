"""
Bearer tokens per scope.

Epoch keys are secrets: anyone holding a scope's keys can compute every
member's lane. DEAD_TOKENS_FILE names a file of lines

    <scope> <sha256 hex of the token>

and a request for a scope's keys or leases needs a token listed for that
scope. Scope '*' covers every scope and /metrics. Any listed token may draw
entropy. /health and /status stay open. The file holds hashes only, so
reading it gives no token away; `dead token SCOPE` makes a token and its line.

Without a file, auth is off: DEAD logs a warning at startup and /health
carries the warning auth_off.
"""

import hashlib
import secrets
from typing import Dict, Optional, Set, Tuple

ANY_SCOPE = "*"


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def new_token() -> Tuple[str, str]:
    """A fresh token and its hash."""
    token = secrets.token_urlsafe(32)
    return token, hash_token(token)


class Tokens:
    def __init__(self, scopes_by_hash: Dict[str, Set[str]]):
        self.scopes_by_hash = scopes_by_hash

    @classmethod
    def load(cls, path: str) -> "Tokens":
        scopes: Dict[str, Set[str]] = {}
        with open(path) as f:
            for n, line in enumerate(f, 1):
                line = line.split("#", 1)[0].strip()
                if not line:
                    continue
                fields = line.split()
                if len(fields) != 2 or len(fields[1]) != 64:
                    raise ValueError(f"{path}:{n}: expected '<scope> <sha256 hex>'")
                scope, digest = fields
                try:
                    bytes.fromhex(digest)
                except ValueError:
                    raise ValueError(f"{path}:{n}: token hash is not hex") from None
                scopes.setdefault(digest.lower(), set()).add(scope)
        if not scopes:
            raise ValueError(f"{path} lists no tokens")
        return cls(scopes)

    def check(self, authorization: Optional[str], scope: Optional[str]) -> Optional[Tuple[int, str]]:
        """
        None if the request may go ahead, else (HTTP status, reason). scope
        None means any listed token will do; ANY_SCOPE means only a '*' token.
        """
        if not authorization or not authorization.lower().startswith("bearer "):
            return 401, "no_token"
        # hashed first, so the lookup's timing says nothing about the token
        granted = self.scopes_by_hash.get(hash_token(authorization[7:].strip()))
        if granted is None:
            return 401, "bad_token"
        if scope is None or ANY_SCOPE in granted or scope in granted:
            return None
        return 403, "wrong_scope"
