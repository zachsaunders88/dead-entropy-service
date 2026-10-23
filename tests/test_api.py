import subprocess
import sys

import dead


def test_public_api_imports_without_service_or_http_deps():
    # a member needs neither fastapi nor requests until it talks HTTP
    code = "import sys, dead; print(sorted(m for m in ('fastapi', 'requests', 'uvicorn') if m in sys.modules))"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout
    assert out.strip() == "[]"


def test_everything_in_all_exists():
    assert all(hasattr(dead, name) for name in dead.__all__)
