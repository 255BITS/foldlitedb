"""Exercise the narrated demo against the installed wheel and real Chromium."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

from foldlitedb import View, __version__

ROOT = Path(__file__).resolve().parents[2]
DEMO = ROOT / "videos" / "streaming-ux"


@pytest.mark.browser
def test_streaming_walkthrough(tmp_path):
    if (ROOT / "PKG-INFO").is_file() and not DEMO.is_dir():
        pytest.skip("The source distribution omits the video project")

    subprocess.run(
        [sys.executable, "-I", str(DEMO / "demo.py"), "--capture", "--output", str(tmp_path)],
        cwd=tmp_path,
        check=True,
        timeout=120,
    )
    actual = json.loads((tmp_path / "verification.json").read_text(encoding="utf-8"))
    recorded = json.loads((DEMO / "verification.json").read_text(encoding="utf-8"))
    assert actual["foldlitedb_version"] == __version__
    assert actual["module_sha256"] == View.bundled("metrics").sha256
    if recorded["foldlitedb_version"] == __version__:
        assert actual["module_sha256"] == recorded["module_sha256"]
    # A later release may rebuild Wasm. Keep checking every user-visible result
    # and cursor transition against the release shown in the recording.
    for field in ("stages", "rows", "native_change_pages"):
        assert actual[field] == recorded[field]
    assert actual["page_errors"] == []
