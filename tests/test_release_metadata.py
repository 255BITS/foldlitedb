"""Exercise the upgrade and portable SDK claims checked during release."""

import json
from pathlib import Path
import runpy

import pytest

ROOT = Path(__file__).resolve().parents[1]
CHECK = runpy.run_path(str(ROOT / "scripts/check_release_metadata.py"))["check"]
PACKAGE = json.loads((ROOT / "views/package.json").read_text(encoding="utf-8"))


def test_release_guides_match_package():
    CHECK(ROOT, tag="v" + PACKAGE["version"])


@pytest.mark.parametrize(("guide", "current", "outdated"), [
    ("docs/upgrading.html", "foldlitedb==" + PACKAGE["version"], "foldlitedb==0.0.1"),
    ("docs/pages.json", "Upgrade to " + PACKAGE["version"], "Upgrade to 0.0.1"),
    ("views/README.md", PACKAGE["engines"]["node"], "20 or newer"),
    ("views/README.md", "`documents`", "another module"),
])
def test_release_check_rejects_outdated_guide(monkeypatch, guide, current, outdated):
    read_text = Path.read_text

    def stale(path, *args, **kwargs):
        text = read_text(path, *args, **kwargs)
        return text.replace(current, outdated) if path == ROOT / guide else text

    monkeypatch.setattr(Path, "read_text", stale)
    with pytest.raises(ValueError, match=guide):
        CHECK(ROOT)
