from __future__ import annotations

import hashlib
import json
import os
import sys
import tempfile
import threading
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# Ensure project root is on sys.path for package imports
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from client.src.local_state import LocalState
from client.src.retry_worker import process_pending_updates, start_retry_worker
from client.src.update_manager import process_received_file

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

PASS = "\033[92mPASS\033[0m"
FAIL = "\033[91mFAIL\033[0m"

_results: list[tuple[str, bool]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    status = PASS if condition else FAIL
    suffix = f"  ({detail})" if detail and not condition else ""
    print(f"  [{status}] {name}{suffix}")
    _results.append((name, condition))


def make_local_state(tmp_dir: Path, client_id: str = "client_a") -> LocalState:
    """Create a LocalState backed by an isolated temporary directory."""
    return LocalState(client_id, base_dir=tmp_dir)


def random_bytes(size: int = 1024) -> bytes:
    return os.urandom(size)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ---------------------------------------------------------------------------
# Test 1 - Direct install without lock
# ---------------------------------------------------------------------------

def test_direct_install() -> None:
    print("\n[TEST 1] Direct install (no lock)")

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        ls = make_local_state(base)

        file_data = random_bytes(1024)
        h = sha256(file_data)

        header = {
            "action": "FILE_TRANSFER",
            "app_name": "calculator.exe",
            "version": 1,
            "hash": h,
            "request_id": 1,
        }

        result = process_received_file(ls, header, file_data, log_func=print)
        check("process_received_file returns True", result)

        installed = base / "downloads" / "calculator.exe"
        check("File exists in downloads/", installed.exists())
        check("On-disk content matches", installed.read_bytes() == file_data)

        state = json.loads((base / "data" / "client_state.json").read_text(encoding="utf-8"))
        app_entry = state.get("apps", {}).get("calculator.exe", {})
        check("client_state.json has correct version", app_entry.get("version") == 1)
        check("client_state.json has correct hash", app_entry.get("hash") == h)

        pending_new = base / "pending_updates" / "calculator.exe.new"
        pending_meta = base / "pending_updates" / "calculator.exe.meta"
        check("No .new in pending_updates/", not pending_new.exists())
        check("No .meta in pending_updates/", not pending_meta.exists())


# ---------------------------------------------------------------------------
# Test 2 - Update while locked goes to pending_updates/
# ---------------------------------------------------------------------------

def test_pending_when_locked() -> None:
    print("\n[TEST 2] Update with active lock -> pending_updates/")

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        ls = make_local_state(base)

        # Install version 1
        v1_data = random_bytes(1024)
        v1_hash = sha256(v1_data)
        ls.write_installed_file("notes.exe", v1_data, 1, v1_hash)

        # Lock the application
        ls.lock_app("notes.exe")
        check("Lock created", ls.is_app_locked("notes.exe"))

        # Receive version 2
        v2_data = random_bytes(1024)
        v2_hash = sha256(v2_data)

        header = {
            "action": "FILE_TRANSFER",
            "app_name": "notes.exe",
            "version": 2,
            "hash": v2_hash,
            "request_id": 2,
        }

        result = process_received_file(ls, header, v2_data, log_func=print)
        check("process_received_file returns True", result)

        pending_new = base / "pending_updates" / "notes.exe.new"
        pending_meta = base / "pending_updates" / "notes.exe.meta"
        check(".new exists in pending_updates/", pending_new.exists())
        check(".meta exists in pending_updates/", pending_meta.exists())

        # client_state.json must remain at installed v1
        state = json.loads((base / "data" / "client_state.json").read_text(encoding="utf-8"))
        app_entry = state.get("apps", {}).get("notes.exe", {})
        check("client_state.json stays at installed v1", app_entry.get("version") == 1)

        # Installed file must still be v1
        installed = base / "downloads" / "notes.exe"
        check("downloads/notes.exe remains v1", installed.read_bytes() == v1_data)

        # meta must describe v2
        meta = json.loads(pending_meta.read_text(encoding="utf-8"))
        check(".meta contains version=2", meta.get("version") == 2)
        check(".meta contains correct hash", meta.get("hash") == v2_hash)


# ---------------------------------------------------------------------------
# Test 3 - Retry worker applies update after unlock
# ---------------------------------------------------------------------------

def test_retry_applies_after_unlock() -> None:
    print("\n[TEST 3] Retry worker applies update after unlock")

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        ls = make_local_state(base)

        # Install v1 and lock
        v1_data = random_bytes(1024)
        v1_hash = sha256(v1_data)
        ls.write_installed_file("game.exe", v1_data, 1, v1_hash)
        ls.lock_app("game.exe")

        # Stage v2 as pending
        v2_data = random_bytes(1024)
        v2_hash = sha256(v2_data)
        ls.write_pending_update("game.exe", v2_data, 2, v2_hash)

        logs: list[str] = []

        # First pass: still locked, do not apply
        process_pending_updates(ls, log_func=logs.append)
        check("Retry does not apply while locked", ls.is_app_locked("game.exe"))
        locked_log = any("still locked" in msg for msg in logs)
        check("Retry logs that the app is locked", locked_log)

        # Unlock
        ls.unlock_app("game.exe")
        check("Lock removed", not ls.is_app_locked("game.exe"))

        logs.clear()

        # Second pass: apply
        process_pending_updates(ls, log_func=logs.append)

        installed = base / "downloads" / "game.exe"
        check("downloads/game.exe updated to v2", installed.read_bytes() == v2_data)

        state = json.loads((base / "data" / "client_state.json").read_text(encoding="utf-8"))
        app_entry = state.get("apps", {}).get("game.exe", {})
        check("client_state.json updated to v2", app_entry.get("version") == 2)
        check("client_state.json has correct hash", app_entry.get("hash") == v2_hash)

        applied_log = any("Applied update" in msg for msg in logs)
        check("Retry logs successful apply", applied_log)

        pending_new = base / "pending_updates" / "game.exe.new"
        pending_meta = base / "pending_updates" / "game.exe.meta"
        check(".new removed after apply", not pending_new.exists())
        check(".meta removed after apply", not pending_meta.exists())


# ---------------------------------------------------------------------------
# Test 4 - Orphan .meta without .new is cleaned
# ---------------------------------------------------------------------------

def test_orphan_meta_cleanup() -> None:
    print("\n[TEST 4] Orphan .meta without .new cleaned by retry worker")

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        ls = make_local_state(base)

        meta_path = base / "pending_updates" / "calculator.exe.meta"
        meta_path.write_text(
            json.dumps({"version": 2, "hash": "abc123"}),
            encoding="utf-8",
        )

        check(".meta exists before retry", meta_path.exists())
        check(".new does not exist before retry", not (base / "pending_updates" / "calculator.exe.new").exists())

        logs: list[str] = []
        process_pending_updates(ls, log_func=logs.append)

        check(".meta deleted by retry worker", not meta_path.exists())
        orphan_log = any("orphaned metadata" in msg for msg in logs)
        check("Retry logs orphan .meta deletion", orphan_log)


# ---------------------------------------------------------------------------
# Test 5 - Orphan .new without .meta is cleaned
# ---------------------------------------------------------------------------

def test_orphan_new_cleanup() -> None:
    print("\n[TEST 5] Orphan .new without .meta cleaned by retry worker")

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        ls = make_local_state(base)

        new_path = base / "pending_updates" / "notes.exe.new"
        new_path.write_bytes(random_bytes(512))

        check(".new exists before retry", new_path.exists())
        check(".meta does not exist before retry", not (base / "pending_updates" / "notes.exe.meta").exists())

        logs: list[str] = []
        process_pending_updates(ls, log_func=logs.append)

        check(".new deleted by retry worker", not new_path.exists())
        orphan_log = any("orphaned binary" in msg for msg in logs)
        check("Retry logs orphan .new deletion", orphan_log)


# ---------------------------------------------------------------------------
# Test 6 - Full isolation between two client instances
# ---------------------------------------------------------------------------

def test_instance_isolation() -> None:
    print("\n[TEST 6] Full isolation between two client instances")

    with tempfile.TemporaryDirectory() as tmp_a, tempfile.TemporaryDirectory() as tmp_b:
        base_a = Path(tmp_a)
        base_b = Path(tmp_b)

        ls_a = make_local_state(base_a, client_id="client_iso_a")
        ls_b = make_local_state(base_b, client_id="client_iso_b")

        # Instance A downloads calculator.exe
        data_a = random_bytes(1024)
        hash_a = sha256(data_a)
        ls_a.write_installed_file("calculator.exe", data_a, 1, hash_a)

        # Instance B downloads notes.exe
        data_b = random_bytes(2048)
        hash_b = sha256(data_b)
        ls_b.write_installed_file("notes.exe", data_b, 1, hash_b)

        a_calc = base_a / "downloads" / "calculator.exe"
        b_calc = base_b / "downloads" / "calculator.exe"
        b_notes = base_b / "downloads" / "notes.exe"
        a_notes = base_a / "downloads" / "notes.exe"

        check("Instance A has calculator.exe", a_calc.exists())
        check("Instance B does not have calculator.exe", not b_calc.exists())
        check("Instance B has notes.exe", b_notes.exists())
        check("Instance A does not have notes.exe", not a_notes.exists())

        state_a = json.loads((base_a / "data" / "client_state.json").read_text(encoding="utf-8"))
        state_b = json.loads((base_b / "data" / "client_state.json").read_text(encoding="utf-8"))

        check("client_state.json A has calculator.exe", "calculator.exe" in state_a.get("apps", {}))
        check("client_state.json A does NOT have notes.exe", "notes.exe" not in state_a.get("apps", {}))
        check("client_state.json B has notes.exe", "notes.exe" in state_b.get("apps", {}))
        check("client_state.json B does NOT have calculator.exe", "calculator.exe" not in state_b.get("apps", {}))

        ls_a.lock_app("calculator.exe")
        check("Lock on A does not affect B", not ls_b.is_app_locked("calculator.exe"))

        check("client_id A is correct", state_a.get("client_id") == "client_iso_a")
        check("client_id B is correct", state_b.get("client_id") == "client_iso_b")


# ---------------------------------------------------------------------------
# Test 7 - Newer update overwrites older pending
# ---------------------------------------------------------------------------

def test_newer_update_overwrites_pending() -> None:
    print("\n[TEST 7] Newer update overwrites older pending")

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        ls = make_local_state(base)

        # Install v1 and lock
        v1_data = random_bytes(512)
        v1_hash = sha256(v1_data)
        ls.write_installed_file("calculator.exe", v1_data, 1, v1_hash)
        ls.lock_app("calculator.exe")

        # Receive v2 -> pending
        v2_data = random_bytes(512)
        v2_hash = sha256(v2_data)
        ls.write_pending_update("calculator.exe", v2_data, 2, v2_hash)

        meta_path = base / "pending_updates" / "calculator.exe.meta"
        meta_v2 = json.loads(meta_path.read_text(encoding="utf-8"))
        check("Pending contains v2 after first update", meta_v2.get("version") == 2)

        # Receive v3 -> overwrite pending
        v3_data = random_bytes(512)
        v3_hash = sha256(v3_data)
        ls.write_pending_update("calculator.exe", v3_data, 3, v3_hash)

        meta_v3 = json.loads(meta_path.read_text(encoding="utf-8"))
        check("Pending contains v3 after second update", meta_v3.get("version") == 3)
        check(".new contains v3 bytes", (base / "pending_updates" / "calculator.exe.new").read_bytes() == v3_data)

        # Unlock and apply
        ls.unlock_app("calculator.exe")
        process_pending_updates(ls, log_func=print)

        installed = base / "downloads" / "calculator.exe"
        check("Installs v3, not v2", installed.read_bytes() == v3_data)

        state = json.loads((base / "data" / "client_state.json").read_text(encoding="utf-8"))
        check("client_state.json has version 3", state.get("apps", {}).get("calculator.exe", {}).get("version") == 3)


# ---------------------------------------------------------------------------
# Test 8 - Retry worker runs as a background thread
# ---------------------------------------------------------------------------

def test_retry_worker_background() -> None:
    print("\n[TEST 8] Retry worker applies automatically in background")

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        ls = make_local_state(base)

        # Install v1
        v1_data = random_bytes(512)
        v1_hash = sha256(v1_data)
        ls.write_installed_file("game.exe", v1_data, 1, v1_hash)

        # Stage v2 as pending
        v2_data = random_bytes(512)
        v2_hash = sha256(v2_data)
        ls.write_pending_update("game.exe", v2_data, 2, v2_hash)

        stop_event = threading.Event()
        logs: list[str] = []

        thread = start_retry_worker(ls, stop_event=stop_event, log_func=logs.append)
        check("Retry worker thread started", thread.is_alive())

        deadline = time.time() + 8
        applied = False
        while time.time() < deadline:
            installed = base / "downloads" / "game.exe"
            if installed.exists() and installed.read_bytes() == v2_data:
                applied = True
                break
            time.sleep(0.2)

        stop_event.set()
        thread.join(timeout=3)

        check("Retry worker applied update in background", applied)
        check("Thread stopped after stop_event", not thread.is_alive())


# ---------------------------------------------------------------------------
# Test 9 - Hash mismatch rejects file (no ACK path)
# ---------------------------------------------------------------------------

def test_hash_mismatch_rejected() -> None:
    print("\n[TEST 9] Hash mismatch -> file rejected, not saved")

    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        ls = make_local_state(base)

        file_data = random_bytes(1024)
        wrong_hash = "0" * 64  # intentionally wrong

        header = {
            "action": "FILE_TRANSFER",
            "app_name": "calculator.exe",
            "version": 1,
            "hash": wrong_hash,
            "request_id": 1,
        }

        logs: list[str] = []
        result = process_received_file(ls, header, file_data, log_func=logs.append)

        check("process_received_file returns False", not result)
        check("File not saved in downloads/", not (base / "downloads" / "calculator.exe").exists())
        check("File not saved in pending_updates/", not (base / "pending_updates" / "calculator.exe.new").exists())

        mismatch_log = any("hash mismatch" in msg.lower() for msg in logs)
        check("Hash mismatch logged", mismatch_log)

        state = json.loads((base / "data" / "client_state.json").read_text(encoding="utf-8"))
        check("client_state.json does not contain rejected app", "calculator.exe" not in state.get("apps", {}))


# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

def print_summary() -> None:
    print("\n" + "=" * 55)
    print("TEST SUMMARY")
    print("=" * 55)

    passed = sum(1 for _, ok in _results if ok)
    failed = sum(1 for _, ok in _results if not ok)
    total = len(_results)

    if failed:
        print(f"\nFailed checks ({failed}):")
        for name, ok in _results:
            if not ok:
                print(f"  {FAIL}  {name}")

    print(f"\nResult: {passed}/{total} tests passed")
    if failed == 0:
        print(f"\n{PASS} All tests passed!")
    else:
        print(f"\n{FAIL} {failed} checks failed.")
    print("=" * 55)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    print("=" * 55)
    print("CLIENT TESTS - local validation without server")
    print("=" * 55)

    test_direct_install()
    test_pending_when_locked()
    test_retry_applies_after_unlock()
    test_orphan_meta_cleanup()
    test_orphan_new_cleanup()
    test_instance_isolation()
    test_newer_update_overwrites_pending()
    test_retry_worker_background()
    test_hash_mismatch_rejected()

    print_summary()

    failed_count = sum(1 for _, ok in _results if not ok)
    sys.exit(0 if failed_count == 0 else 1)