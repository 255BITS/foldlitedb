"""Build an independent Rust consumer with both serde_json object backends."""

import json
from pathlib import Path
import subprocess
import tempfile
import tomllib

ENGINE = Path(__file__).resolve().parents[1] / "native" / "engine"


def check():
    dependencies = tomllib.loads((ENGINE / "Cargo.toml").read_text(encoding="utf-8"))["dev-dependencies"]
    # Reuse the public-API integration tests and their dependencies. Resolve the
    # consumer from scratch, outside the engine workspace and its Cargo.lock.
    manifest = f"""
[workspace]

[package]
name = "foldlitedb-consumer"
version = "0.0.0"
edition = "2021"
publish = false

[dependencies]
foldlitedb-portable-engine = {{ path = {json.dumps(ENGINE.as_posix(), ensure_ascii=False)} }}
serde_json = "1"

[dev-dependencies]
wat = "{dependencies["wat"]}"
tempfile = "{dependencies["tempfile"]}"

[[test]]
name = "range_queries"
path = {json.dumps((ENGINE / "tests/range_queries.rs").as_posix(), ensure_ascii=False)}
"""
    with tempfile.TemporaryDirectory(prefix="foldlitedb-consumer-") as directory:
        (Path(directory) / "Cargo.toml").write_text(manifest, encoding="utf-8")
        subprocess.run(["cargo", "generate-lockfile"], cwd=directory, check=True)
        for flags in ([], ["--features", "serde_json/preserve_order"]):
            print("Testing Rust consumer with", flags[-1] if flags else "default features", flush=True)
            subprocess.run(["cargo", "test", "--locked", *flags], cwd=directory, check=True)


if __name__ == "__main__":
    check()
