"""Kill a real process at every file operation, and damage files at every byte.

``crash_shim.c`` counts file-mutating calls and sends SIGKILL before, after or
halfway through call N. Enumerating N replaces timing luck with full coverage.
SIGKILL keeps the page cache: this checks process death, not power loss.
"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys

import pytest

from foldlitedb import Database, DatabaseError, Document, OrderedFold, View
from foldlitedb.projection import materialize_jsonl_view

SHIM = Path(__file__).with_name("fixtures") / "crash_shim.c"
WORKERS = min(8, os.cpu_count() or 1)

# The child re-imports this file for the shared documents and projection view.
CHILD = """
import importlib.util, sys
spec = importlib.util.spec_from_file_location("crash_cases", sys.argv[1])
cases = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cases)
cases.SCENARIOS[sys.argv[2]][1](cases.Path(sys.argv[3]), lambda text: print(text, flush=True))
"""


def documents(start, count):
    return [Document(f"d{n}", {"metric": "ab"[n % 2], "value": n + 0.1}, n, "s") for n in range(start, start + count)]


BASE = [documents(0, 2), documents(2, 1)]
ADDED = [documents(3, 1), documents(4, 3)]


def oracle(accepted):
    totals = {}
    for document in accepted:
        count, total = totals.get(document.payload["metric"], (0, 0.0))
        totals[document.payload["metric"]] = (count + 1, total + document.payload["value"])
    return totals


def rows(database):
    return {row.key: (row.result["count"], row.result["sum"]) for row in database.rows()}


def seed(path, batches=BASE):
    with Database(path) as database:
        for batch in batches:
            database.ingest(batch)


def external(count):
    return [{"n": n, "key": "abc"[n % 3], "value": n} for n in range(1, count + 1)]


def project(path, count, generation="one"):
    source = external(count)

    def read_page(cursor, limit=3):
        found = [row for row in source if row["n"] > int(cursor or 0)][:limit]
        return found, [str(row["n"]) for row in found], {}

    view = View("trace", version="1",
                map=lambda document: [(document.payload["document"]["key"], document.payload["document"]["value"])],
                reducer=OrderedFold([], lambda state, value: state + [value], version="1"))
    result = asyncio.run(materialize_jsonl_view(
        path, generation=generation, view=view, read_page=read_page, target_cursor=str(count),
        target_position=count, document_position=lambda row: row["n"], cursor_position=lambda cursor: int(cursor or 0)))
    return {row.key: row.state for row in result}


def projected(count):
    return {key: [n for n in range(1, count + 1) if "abc"[n % 3] == key] for key in "abc"[:max(0, count)]
            if any("abc"[n % 3] == key for n in range(1, count + 1))}


# Child operations. Each announces what the caller was told, after it was told. ---

def arm(path):
    Path(str(path) + ".arm").touch()


def do_append(path, say):
    database = Database(path)
    arm(path)
    for index, batch in enumerate(ADDED):
        database.ingest(batch)
        say(f"ack {index}")
    os._exit(0)


def do_create(path, say):
    arm(path)
    database = Database(path)
    for index, batch in enumerate(BASE + ADDED):
        database.ingest(batch)
        say(f"ack {index}")
    os._exit(0)


def do_checkpoint(path, say):
    database = Database(path)
    database.ingest(ADDED[0])
    arm(path)
    database.checkpoint()
    os._exit(0)


def do_close(path, say):
    database = Database(path)
    database.ingest(ADDED[0])
    arm(path)
    database.close()


def do_rebuild(path, say):
    database = Database(path)
    database.ingest(ADDED[0])
    arm(path)
    database.rebuild()
    os._exit(0)


def do_recover(path, say):
    arm(path)
    Database(path).close()


def do_reset(path, say):
    arm(path)
    Database(path, reset=True).close()


def do_migrate(path, say):
    arm(path)
    Database.migrate(path, str(path) + ".new")
    say("ack 0")


def do_project(path, say, count=7, generation="one"):
    arm(path)
    project(path, count, generation)


# Checks run in the parent against whatever files the dead process left. ---------

def check_batches(prior):
    """``prior`` batches existed before the child, which then acknowledged more."""
    batches = BASE + ADDED
    accepted = [document for batch in batches for document in batch]
    boundaries = [sum(map(len, batches[:n])) for n in range(len(batches) + 1)]

    def check(path, acknowledged):
        with Database(path) as database:
            found = list(database.documents())
            assert len(found) in boundaries, "a batch was committed partially"
            assert found == accepted[:len(found)]
            assert boundaries.index(len(found)) >= prior + acknowledged, "an acknowledged batch was lost"
            assert rows(database) == oracle(found)
            for batch in batches:  # Retrying every batch by identity converges.
                database.ingest(batch)
            assert list(database.documents()) == accepted and rows(database) == oracle(accepted)
    return check


def check_unchanged(path, acknowledged):
    accepted = [document for batch in BASE + ADDED[:1] for document in batch]
    with Database(path) as database:
        assert list(database.documents()) == accepted and rows(database) == oracle(accepted)


def check_recovered(path, acknowledged):
    accepted = [document for batch in BASE for document in batch]
    with Database(path) as database:
        assert list(database.documents()) == accepted and rows(database) == oracle(accepted)


def check_reset(path, acknowledged):
    accepted = [document for batch in BASE for document in batch]
    with Database(path) as database:
        assert list(database.documents()) in ([], accepted), "reset left neither the old nor an empty log"
        database.ingest(ADDED[0])


def check_migrated(path, acknowledged):
    accepted = [document for batch in BASE for document in batch]
    source, destination = path.read_bytes(), Path(str(path) + ".new")
    if destination.exists():
        with Database(destination) as database:
            assert list(database.documents()) == accepted, "a partial copy looks like a complete database"
    else:
        assert not acknowledged
        Database.migrate(path, destination)
        with Database(destination) as database:
            assert list(database.documents()) == accepted
    assert path.read_bytes() == source


def check_projected(path, acknowledged):
    assert project(path, 7) == projected(7)
    assert project(path, 8) == projected(8)


def seed_torn(path):
    seed(path)
    with path.open("ab") as log:
        log.write(b"BAT2")


def seed_deleted(path):
    """The log was removed on purpose, and its stable lock file was left behind."""
    seed(path)
    path.unlink()
    Path(str(path) + ".cache").unlink()


SCENARIOS = {
    "recreate": (seed_deleted, do_create, check_batches(0)),
    "create": (lambda path: None, do_create, check_batches(0)),
    "append": (seed, do_append, check_batches(len(BASE))),
    "checkpoint": (seed, do_checkpoint, check_unchanged),
    "close": (seed, do_close, check_unchanged),
    "rebuild": (seed, do_rebuild, check_unchanged),
    "recover": (seed_torn, do_recover, check_recovered),
    "reset": (seed, do_reset, check_reset),
    "migrate": (seed, do_migrate, check_migrated),
    "project-first": (lambda path: None, do_project, check_projected),
    "project-suffix": (lambda path: project(path, 4), do_project, check_projected),
    "project-generation": (lambda path: project(path, 4, "zero"), do_project, check_projected),
}


@pytest.fixture(scope="session")
def shim(tmp_path_factory):
    compiler = shutil.which("cc") or shutil.which("gcc")
    if sys.platform != "linux" or compiler is None:
        pytest.skip("deterministic crash points need Linux and a C compiler")
    output = tmp_path_factory.mktemp("shim") / "crash_shim.so"
    subprocess.run([compiler, "-O1", "-Wall", "-Werror", "-shared", "-fPIC", "-o", output, SHIM, "-ldl"], check=True)
    return output


def run_child(shim, name, path, at, mode):
    log = path.parent / "calls"
    environment = {**os.environ, "LD_PRELOAD": str(shim), "FOLD_CRASH_AT": str(at), "FOLD_CRASH_MODE": mode,
                   "FOLD_CRASH_MATCH": path.name, "FOLD_CRASH_ARM": str(path) + ".arm", "FOLD_CRASH_LOG": str(log)}
    done = subprocess.run([sys.executable, "-c", CHILD, __file__, name, str(path)], env=environment,
                          capture_output=True, text=True, timeout=60)
    calls = [line.split()[1] for line in log.read_text().splitlines()] if log.exists() else []
    return done, calls


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_sigkill_at_every_file_operation(shim, tmp_path, name):
    prepare, _, check = SCENARIOS[name]
    template = tmp_path / "template"
    template.mkdir()
    prepare(template / f"{name}.fold")

    def attempt(at, mode):
        directory = tmp_path / f"{at}-{mode}"
        shutil.copytree(template, directory)
        path = directory / f"{name}.fold"
        done, calls = run_child(shim, name, path, at, mode)
        return path, done, calls

    path, done, calls = attempt(0, "before")
    assert done.returncode == 0, done.stderr
    assert calls, "the shim observed no file operations"
    points = [(at, mode) for at, call in enumerate(calls, 1)
              for mode in (("before", "torn", "after") if call == "write" else ("before", "after"))]

    def examine(point):
        path, done, seen = attempt(*point)
        label = f"{name}: killed {point[1]} call {point[0]} ({seen[-1] if seen else '?'})"
        if done.returncode != -signal.SIGKILL:
            return f"{label}: child was not killed: {done.returncode} {done.stderr[-300:]}"
        try:
            check(path, sum(line.startswith("ack") for line in done.stdout.splitlines()))
            leftovers = [item.name for item in path.parent.iterdir() if item.name.endswith(".tmp")]
            assert not leftovers, f"temporary files were never reclaimed: {leftovers}"
        except Exception as error:
            return f"{label}: {type(error).__name__}: {str(error)[:300]}"
        return None

    with ThreadPoolExecutor(WORKERS) as pool:
        failures = [failure for failure in pool.map(examine, points) if failure]
    if os.environ.get("FOLD_FUZZ_STATS"):
        with open(os.environ["FOLD_FUZZ_STATS"], "a", encoding="utf-8") as output:
            output.write(json.dumps({f"crash-{name}": len(points)}) + "\n")
    assert not failures, f"{len(failures)} of {len(points)} crash points failed:\n" + "\n".join(failures)


# --- Damage in place. ---------------------------------------------------------------

@pytest.fixture(scope="module")
def sample(tmp_path_factory):
    path = tmp_path_factory.mktemp("sample") / "sample.fold"
    ends = []
    with Database(path) as database:
        for batch in BASE + ADDED:
            ends.append(database.stats()["log"]["bytes"])
            database.ingest(batch)
        ends.append(database.stats()["log"]["bytes"])
    return path.read_bytes(), Path(str(path) + ".cache").read_bytes(), ends


@pytest.mark.parametrize("lock", ["complete", "missing"])
def test_truncated_header_of_an_initialized_log_is_never_mistaken_for_a_new_one(sample, tmp_path, lock):
    """Only an incomplete lock marker proves that no batch was ever accepted."""
    log, _, _ = sample
    path = tmp_path / "short.fold"
    for size in range(1, 56):
        path.write_bytes(log[:size])
        Path(str(path) + ".lock").unlink(missing_ok=True)
        if lock == "complete":
            Path(str(path) + ".lock").write_bytes(b"FOLDLOCK2")
        with pytest.raises(DatabaseError, match="incomplete header"):
            Database(path)
        assert path.read_bytes() == log[:size]


@pytest.mark.parametrize("cached", [False, True])
def test_emptied_log_beside_a_complete_lock_is_an_error(sample, tmp_path, cached):
    """Lost data must not look like a new database; starting over stays possible."""
    _, cache, _ = sample
    path = tmp_path / "emptied.fold"
    lock = Path(str(path) + ".lock")
    path.write_bytes(b"")
    lock.write_bytes(b"FOLDLOCK2")
    if cached:
        Path(str(path) + ".cache").write_bytes(cache)
    for _ in range(2):  # The refusal must not itself destroy the evidence.
        with pytest.raises(DatabaseError, match="log is empty.*backup"):
            Database(path)
        assert path.read_bytes() == b"" and lock.read_bytes() == b"FOLDLOCK2"
    with Database(path, reset=True) as database:
        database.ingest(BASE[0])
    with Database(path) as database:
        assert list(database.documents()) == BASE[0]


@pytest.mark.parametrize("lock", [None, b"", b"FOLD"])
def test_empty_log_without_a_complete_lock_is_a_new_database(tmp_path, lock):
    path = tmp_path / "new.fold"
    path.write_bytes(b"")
    if lock is not None:
        Path(str(path) + ".lock").write_bytes(lock)
    with Database(path) as database:
        assert list(database.documents()) == []


@pytest.mark.parametrize("cached", [False, True])
def test_final_frame_truncated_at_every_byte(sample, tmp_path, cached):
    log, cache, ends = sample
    kept = [document for batch in (BASE + ADDED)[:-1] for document in batch]
    path = tmp_path / "torn.fold"
    for size in range(ends[-2], ends[-1]):
        path.write_bytes(log[:size])
        if cached:  # The checkpoint covers the frame that is now torn.
            Path(str(path) + ".cache").write_bytes(cache)
        with Database(path) as database:
            assert list(database.documents()) == kept, size
            assert rows(database) == oracle(kept), size
            assert database.stats()["log"]["recovered_tail_bytes"] == size - ends[-2]
            database.ingest(ADDED[-1])
            assert rows(database) == oracle(kept + ADDED[-1])
            database._close_without_checkpoint()
        assert path.read_bytes() == log, "recovery and retry must reproduce the same log"


def test_flipping_any_byte_of_a_complete_log_is_an_error(sample, tmp_path):
    log, cache, _ = sample
    path = tmp_path / "flipped.fold"
    survived = []
    for at in range(len(log)):
        damaged = bytearray(log)
        damaged[at] ^= 1 << (at % 8)
        for keep_cache in (False, True):
            path.write_bytes(damaged)
            Path(str(path) + ".cache").unlink(missing_ok=True)
            if keep_cache:
                Path(str(path) + ".cache").write_bytes(cache)
            try:
                Database(path)._close_without_checkpoint()
                survived.append((at, keep_cache))
            except DatabaseError:
                pass
            assert path.read_bytes() == damaged, "a rejected log must not be modified"
    assert not survived


def test_flipping_any_byte_of_a_cache_rebuilds_from_the_log(sample, tmp_path):
    log, cache, _ = sample
    accepted = [document for batch in BASE + ADDED for document in batch]
    path = tmp_path / "cached.fold"
    path.write_bytes(log)
    for at in range(len(cache)):
        damaged = bytearray(cache)
        damaged[at] ^= 1 << (at % 8)
        Path(str(path) + ".cache").write_bytes(damaged)
        with Database(path) as database:
            assert database.stats()["cache"]["status"] == "invalid", at
            assert rows(database) == oracle(accepted), at
            assert list(database.documents()) == accepted
            database._close_without_checkpoint()
    assert path.read_bytes() == log
