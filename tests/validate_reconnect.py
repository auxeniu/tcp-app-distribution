"""
validate_reconnect.py - Reconnect + CHECK_UPDATES validation for the client

What this demonstrates:
  1. A real client downloads an application from the server
  2. The client stops (goes offline)
  3. A new version of the same application is published on the server
  4. The client starts again with the same instance
  5. On reconnect, the client runs CHECK_UPDATES and picks up the new version

This script starts the server and client on its own, prepares demo data, and
explicitly verifies the update on disk and in client_state.json.

Run:
    python tests/validate_reconnect.py
"""

from __future__ import annotations

import json
import queue
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import generate_demo_apps  # noqa: E402 - requires PROJECT_ROOT on sys.path

SERVER_APPS_DIR = PROJECT_ROOT / "server" / "apps"
SERVER_DATA_DIR = PROJECT_ROOT / "server" / "data"
APPS_MANIFEST_PATH = SERVER_DATA_DIR / "apps_manifest.json"
DOWNLOADS_REGISTRY_PATH = SERVER_DATA_DIR / "downloads_registry.json"

INSTANCES_DIR = PROJECT_ROOT / "client_instances"
CLIENT_INSTANCE = "client_reconnect"
CLIENT_ID = "client_reconnect"

CLIENT_INSTANCE_DIR = INSTANCES_DIR / CLIENT_INSTANCE
CLIENT_DOWNLOADS_DIR = CLIENT_INSTANCE_DIR / "downloads"
CLIENT_STATE_PATH = CLIENT_INSTANCE_DIR / "data" / "client_state.json"

HOST = "127.0.0.1"
PORT = 9000

APP_NAME = "notes.exe"
APP_V1_BYTES = generate_demo_apps.pad_bytes(b"NOTES_DEMO_V1", 5120)
APP_V2_BYTES = generate_demo_apps.pad_bytes(b"NOTES_DEMO_V2", 5120)

PASS = "\033[92mPASS\033[0m"
FAIL = "\033[91mFAIL\033[0m"
INFO = "\033[94mINFO\033[0m"

_results: list[tuple[str, bool]] = []


# ---------------------------------------------------------------------------
# Output helpers
# ---------------------------------------------------------------------------

def check(name: str, condition: bool, detail: str = "") -> None:
    status = PASS if condition else FAIL
    suffix = f"\n        -> {detail}" if detail and not condition else ""
    print(f"  [{status}] {name}{suffix}")
    _results.append((name, condition))


def info(msg: str) -> None:
    print(f"  [{INFO}] {msg}")


def section(title: str) -> None:
    print(f"\n{'-' * 55}")
    print(f"  {title}")
    print(f"{'-' * 55}")


# ---------------------------------------------------------------------------
# File helpers
# ---------------------------------------------------------------------------

def write_demo_apps() -> None:
    SERVER_DATA_DIR.mkdir(parents=True, exist_ok=True)
    generate_demo_apps.write_demo_app_binaries(reset_manifest=False)


def reset_server_state() -> None:
    APPS_MANIFEST_PATH.write_text("{}", encoding="utf-8")
    DOWNLOADS_REGISTRY_PATH.write_text("{}", encoding="utf-8")


def cleanup_client_instance() -> None:
    if CLIENT_INSTANCE_DIR.exists():
        shutil.rmtree(CLIENT_INSTANCE_DIR)


def read_client_state() -> dict:
    if not CLIENT_STATE_PATH.exists():
        return {}
    try:
        return json.loads(CLIENT_STATE_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}


def read_manifest() -> dict:
    if not APPS_MANIFEST_PATH.exists():
        return {}
    try:
        return json.loads(APPS_MANIFEST_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}


# ---------------------------------------------------------------------------
# Generic subprocess runner with stdout reader thread
# ---------------------------------------------------------------------------

class ProcessRunner:
    def __init__(self, name: str, cmd: list[str], cwd: Path) -> None:
        self.name = name
        self.cmd = cmd
        self.cwd = cwd
        self.proc: subprocess.Popen | None = None
        self.output_queue: queue.Queue[str] = queue.Queue()
        self.reader_thread: threading.Thread | None = None

    def start(self) -> None:
        self.proc = subprocess.Popen(
            self.cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            cwd=str(self.cwd),
        )
        self.reader_thread = threading.Thread(target=self._reader_loop, daemon=True)
        self.reader_thread.start()

    def _reader_loop(self) -> None:
        if not self.proc or not self.proc.stdout:
            return
        try:
            for line in self.proc.stdout:
                if not line:
                    break
                self.output_queue.put(line.rstrip("\n"))
        except Exception:
            pass

    def send(self, command: str) -> None:
        if not self.proc or self.proc.poll() is not None:
            raise RuntimeError(f"Process {self.name} is no longer running.")
        assert self.proc.stdin is not None
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()

    def wait_for_output(self, markers: list[str], timeout: float = 15.0) -> str:
        collected: list[str] = []
        deadline = time.time() + timeout

        while time.time() < deadline:
            if self.proc and self.proc.poll() is not None:
                break
            try:
                line = self.output_queue.get(timeout=0.2)
                collected.append(line)
                print(f"    [{self.name}] {line}")
                if any(marker in line for marker in markers):
                    break
            except queue.Empty:
                continue

        return "\n".join(collected)

    def collect_for(self, seconds: float = 1.5) -> str:
        collected: list[str] = []
        deadline = time.time() + seconds

        while time.time() < deadline:
            try:
                line = self.output_queue.get(timeout=0.2)
                collected.append(line)
                print(f"    [{self.name}] {line}")
            except queue.Empty:
                continue

        return "\n".join(collected)

    def is_alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def stop(self, graceful_command: str | None = None) -> None:
        if self.proc and self.proc.poll() is None:
            try:
                if graceful_command:
                    self.send(graceful_command)
                    self.proc.wait(timeout=5)
                else:
                    self.proc.terminate()
                    self.proc.wait(timeout=5)
            except Exception:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=3)
                except Exception:
                    self.proc.kill()


# ---------------------------------------------------------------------------
# Server runner
# ---------------------------------------------------------------------------

class ServerRunner(ProcessRunner):
    def __init__(self) -> None:
        super().__init__(
            name="server",
            cmd=[sys.executable, "-m", "server.src.server_main"],
            cwd=PROJECT_ROOT,
        )

    def start_and_wait_ready(self) -> None:
        self.start()
        self.wait_for_output(
            ["Server listening on", "Available commands:"],
            timeout=20,
        )

    def publish(self, app_name: str) -> str:
        self.send(f"publish {app_name}")
        out = self.collect_for(2.0)
        return out


# ---------------------------------------------------------------------------
# Client runner
# ---------------------------------------------------------------------------

class ClientRunner(ProcessRunner):
    def __init__(self, instance_name: str, client_id: str) -> None:
        super().__init__(
            name=instance_name,
            cmd=[
                sys.executable,
                "-m",
                "client.src.main_client",
                "--client-id",
                client_id,
                "--client-instance",
                instance_name,
                "--host",
                HOST,
                "--port",
                str(PORT),
            ],
            cwd=PROJECT_ROOT,
        )

    def start_and_wait_ready(self) -> None:
        self.start()
        self.wait_for_output(
            [
                "Connected successfully",
                "No updates available.",
                "Updates available",
                "Download completed",
                "Available client commands:",
            ],
            timeout=20,
        )

    def download(self, app_name: str) -> str:
        self.send(f"download {app_name}")
        return self.wait_for_output(
            ["Download completed", "Download failed", "does not exist"],
            timeout=20,
        )

    def stop_client(self) -> None:
        self.stop(graceful_command="exit")


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

def validate_reconnect_flow() -> None:
    section("SETUP")
    info("Cleaning up previous client instance...")
    cleanup_client_instance()

    info("Resetting server manifest and registry...")
    reset_server_state()

    info("Writing demo applications...")
    write_demo_apps()

    server = ServerRunner()
    client = ClientRunner(CLIENT_INSTANCE, CLIENT_ID)

    try:
        section("START SERVER")
        server.start_and_wait_ready()
        check("Server started", server.is_alive())

        section("START CLIENT + DOWNLOAD V1")
        client.start_and_wait_ready()
        check("Client started", client.is_alive())

        out = client.download(APP_NAME)
        check("Initial download succeeds", "Download completed" in out, out)

        notes_path = CLIENT_DOWNLOADS_DIR / APP_NAME
        check("notes.exe file exists locally after download", notes_path.exists())

        state = read_client_state()
        app_entry = state.get("apps", {}).get(APP_NAME, {})
        check("client_state.json contains notes.exe after download", APP_NAME in state.get("apps", {}))
        check("Initial local version is 1", app_entry.get("version") == 1)

        if notes_path.exists():
            check("Local content is NOTES_V1", notes_path.read_bytes() == APP_V1_BYTES)

        section("STOP CLIENT (offline)")
        client.stop_client()
        check("Client stopped", not client.is_alive())

        section("PUBLISH V2 ON SERVER")
        info("Overwriting notes.exe with version 2...")
        (SERVER_APPS_DIR / APP_NAME).write_bytes(APP_V2_BYTES)

        info("Running publish notes.exe on server...")
        publish_out = server.publish(APP_NAME)

        manifest = read_manifest()
        app_manifest = manifest.get(APP_NAME, {})
        check("Server manifest contains notes.exe", APP_NAME in manifest)
        check("Server version became 2", app_manifest.get("version") == 2, json.dumps(app_manifest, ensure_ascii=False))
        published_hash = app_manifest.get("hash")
        check("Published hash on server exists", isinstance(published_hash, str) and len(published_hash) == 64, publish_out)

        section("RECONNECT CLIENT + CHECK_UPDATES")
        client = ClientRunner(CLIENT_INSTANCE, CLIENT_ID)
        client.start_and_wait_ready()

        # Collect a bit more output for automatic CHECK_UPDATES
        reconnect_out = client.collect_for(3.0)

        check("Client restarted", client.is_alive())
        check(
            "Update activity appears on reconnect",
            (
                "Updates available" in reconnect_out
                or "Download completed" in reconnect_out
                or "Installed notes.exe v2" in reconnect_out
                or "Installed notes.exe v" in reconnect_out
            ),
            reconnect_out,
        )

        state = read_client_state()
        app_entry = state.get("apps", {}).get(APP_NAME, {})
        check("client_state.json still contains notes.exe", APP_NAME in state.get("apps", {}))
        check("Local version after reconnect is 2", app_entry.get("version") == 2, json.dumps(app_entry, ensure_ascii=False))
        check("Local hash after reconnect matches server manifest", app_entry.get("hash") == published_hash)

        check("notes.exe file exists after reconnect", notes_path.exists())
        if notes_path.exists():
            check("Local content is NOTES_V2 after reconnect", notes_path.read_bytes() == APP_V2_BYTES)

    finally:
        section("SHUTDOWN")
        info("Stopping client...")
        try:
            client.stop_client()
        except Exception:
            pass
        check("Client stopped at end", not client.is_alive() if 'client' in locals() else True)

        info("Stopping server...")
        try:
            server.stop(graceful_command="exit")
        except Exception:
            pass
        check("Server stopped at end", not server.is_alive() if 'server' in locals() else True)


# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

def print_summary() -> None:
    print(f"\n{'=' * 55}")
    print("RECONNECT VALIDATION SUMMARY")
    print(f"{'=' * 55}")

    passed = sum(1 for _, ok in _results if ok)
    failed = sum(1 for _, ok in _results if not ok)
    total = len(_results)

    if failed:
        print(f"\nFailed checks ({failed}):")
        for name, ok in _results:
            if not ok:
                print(f"  {FAIL}  {name}")

    print(f"\nFinal result: {passed}/{total} checks passed")

    if failed == 0:
        print(f"\n{PASS} All checks passed. Reconnect + CHECK_UPDATES works correctly.")
    else:
        print(f"\n{FAIL} {failed} checks failed.")

    print(f"{'=' * 55}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    print("=" * 55)
    print("CLIENT RECONNECT VALIDATION")
    print("=" * 55)

    validate_reconnect_flow()
    print_summary()

    failed_count = sum(1 for _, ok in _results if not ok)
    sys.exit(0 if failed_count == 0 else 1)
