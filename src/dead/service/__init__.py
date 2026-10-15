"""Compatibility package exposing the DEAD server wrapper."""


def __getattr__(name):
    # Imported lazily: the server module starts the reseeder thread and needs
    # FastAPI, which pure-Python submodules (epoch, leases) do not.
    if name in ("main", "serve_forever"):
        from . import dead_server
        return getattr(dead_server, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
