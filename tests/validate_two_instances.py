from __future__ import annotations

import argparse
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
INSTANCES_DIR = PROJECT_ROOT / "client_instances"

INSTANCE_A = "client_iso_a"
INSTANCE_B = "client_iso_b"

CLIENT_ID_A = "client_iso_a"
CLIENT_ID_B = "client_iso_b"

PASS = "\033[92mPASS\033[0m"
FAIL = "\033[91mFAIL\033[0m"
INFO = "\033[94mINFO\033[0m"

_results: list[tuple[str, bool]] = []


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
# Directory / state helpers
# ---------------------------------------------------------------------------

def instance_dir(instance_name: str) -> Path:
    return INSTANCES_DIR / instance_name


def downloads_dir(instance_name: str) -> Path:
    return instance_dir(instance_name) / "downloads"


def pending_dir(instance_name: str) -> Path:
    return instance_dir(instance_name) / "pending_updates"


def state_path(instance_name: str) -> Path:
    return instance_dir(instance_name) / "data" / "client_state.json"


def read_state(instance_name: str) -> dict:
    p = state_path(instance_name)
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}


def list_downloads(instance_name: str) -> list[str]:
    d = downloads_dir(instance_name)
    if not d.exists():
        return []
    return sorted(
        f.name for f in d.iterdir()
        if f.is_file() and not f.name.endswith((".lock", ".tmp"))
    )


def list_pending(instance_name: str) -> list[str]:
    d = pending_dir(instance_name)
    if not d.exists():
        return []
    return sorted(f.name for f in d.iterdir() if f.is_file())


def is_locked(instance_name: str, app_name: str) -> bool:
    return (downloads_dir(instance_name) / f"{app_name}.lock").exists()


def cleanup_instances() -> None:
    for name in [INSTANCE_A, INSTANCE_B]:
        d = instance_dir(name)
        if d.exists():
            shutil.rmtree(d)
            info(f"Removed previous directory: {d.relative_to(PROJECT_ROOT)}")


# ---------------------------------------------------------------------------
# Client subprocess runner
# ---------------------------------------------------------------------------

class ClientRunner:
    """
    Starts a real client process as a subprocess and sends commands via stdin.
    Collects stdout through a dedicated thread; compatible with Windows.
    """

    def __init__(
        self,
        instance_name: str,
        client_id: str,
        host: str,
        port: int,
    ) -> None:
        self.instance_name = instance_name
        self.client_id = client_id
        self.host = host
        self.port = port
        self.proc: subprocess.Popen | None = None
        self.output_queue: queue.Queue[str] = queue.Queue()
        self.reader_thread: threading.Thread | None = None

    def start(self) -> None:
        cmd = [
            sys.executable,
            "-m",
            "client.src.main_client",
            "--client-id",
            self.client_id,
            "--client-instance",
            self.instance_name,
            "--host",
            self.host,
            "--port",
            str(self.port),
        ]

        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            cwd=str(PROJECT_ROOT),
        )

        self.reader_thread = threading.Thread(target=self._reader_loop, daemon=True)
        self.reader_thread.start()

        self._wait_for_output(
            [
                "Connected successfully",
                "No updates",
                "Updates available",
                "Download completed",
                "Available client commands:",
                "client_iso_a>",
                "client_iso_b>",
            ],
            timeout=20,
        )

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

    def send(
        self,
        command: str,
        wait_for: list[str] | None = None,
        timeout: float = 15.0,
    ) -> str:
        if not self.proc or self.proc.poll() is not None:
            raise RuntimeError(f"Process {self.instance_name} is no longer running.")

        assert self.proc.stdin is not None
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()

        if wait_for:
            return self._wait_for_output(wait_for, timeout=timeout)

        time.sleep(1.0)
        return self._drain_output()

    def _drain_output(self) -> str:
        collected: list[str] = []
        while True:
            try:
                line = self.output_queue.get_nowait()
                collected.append(line)
                print(f"    [{self.instance_name}] {line}")
            except queue.Empty:
                break
        return "\n".join(collected)

    def _wait_for_output(self, markers: list[str], timeout: float = 15.0) -> str:
        collected: list[str] = []
        deadline = time.time() + timeout

        while time.time() < deadline:
            if self.proc and self.proc.poll() is not None:
                break

            try:
                line = self.output_queue.get(timeout=0.2)
                collected.append(line)
                print(f"    [{self.instance_name}] {line}")
                if any(marker in line for marker in markers):
                    break
            except queue.Empty:
                continue

        return "\n".join(collected)

    def collect_for(self, seconds: float = 1.5) -> str:
        """
        Collect all available output for a short interval.
        Useful for commands with multi-line output.
        """
        collected: list[str] = []
        deadline = time.time() + seconds

        while time.time() < deadline:
            try:
                line = self.output_queue.get(timeout=0.2)
                collected.append(line)
                print(f"    [{self.instance_name}] {line}")
            except queue.Empty:
                continue

        return "\n".join(collected)

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            try:
                assert self.proc.stdin is not None
                self.proc.stdin.write("exit\n")
                self.proc.stdin.flush()
                self.proc.wait(timeout=5)
            except Exception:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=3)
                except Exception:
                    self.proc.kill()

    def is_alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None


# ---------------------------------------------------------------------------
# Validations
# ---------------------------------------------------------------------------

def validate_directory_isolation() -> None:
    section("CHECK 1 - Isolated directories created")

    expected = [
        (INSTANCE_A, CLIENT_ID_A),
        (INSTANCE_B, CLIENT_ID_B),
    ]

    for instance_name, client_id in expected:
        check(
            f"{instance_name}: instance directory created",
            instance_dir(instance_name).exists(),
            f"Missing: {instance_dir(instance_name)}",
        )
        check(f"{instance_name}: downloads/ exists", downloads_dir(instance_name).exists())
        check(f"{instance_name}: pending_updates/ exists", pending_dir(instance_name).exists())
        check(f"{instance_name}: data/client_state.json exists", state_path(instance_name).exists())

        state = read_state(instance_name)
        check(
            f"{instance_name}: client_id correct in client_state.json",
            state.get("client_id") == client_id,
            f"Found: {state.get('client_id')}",
        )

    check(
        "The two instance directories are different",
        instance_dir(INSTANCE_A) != instance_dir(INSTANCE_B),
    )


def validate_list_apps(client_a: ClientRunner, client_b: ClientRunner) -> None:
    section("CHECK 2 - Both instances see the same app list")

    info("Instance A runs 'list'...")
    client_a.send("list", wait_for=["Available apps", "No apps"], timeout=10)
    out_a = client_a.collect_for(1.5)

    info("Instance B runs 'list'...")
    client_b.send("list", wait_for=["Available apps", "No apps"], timeout=10)
    out_b = client_b.collect_for(1.5)

    a_sees_apps = all(app in out_a for app in ["calculator.exe", "notes.exe", "game.exe"])
    b_sees_apps = all(app in out_b for app in ["calculator.exe", "notes.exe", "game.exe"])

    check("Instance A sees all server apps", a_sees_apps, out_a)
    check("Instance B sees all server apps", b_sees_apps, out_b)


def validate_download_isolation(client_a: ClientRunner, client_b: ClientRunner) -> None:
    section("CHECK 3 - Isolated download: instance A downloads calculator.exe")

    info("Instance A downloads calculator.exe...")
    out = client_a.send(
        "download calculator.exe",
        wait_for=["Download completed", "Download failed", "does not exist"],
        timeout=20,
    )
    time.sleep(1)

    downloads_a = list_downloads(INSTANCE_A)
    downloads_b = list_downloads(INSTANCE_B)

    info(f"Instance A downloads/: {downloads_a}")
    info(f"Instance B downloads/: {downloads_b}")

    check(
        "Download calculator.exe succeeds on instance A",
        "Download completed" in out,
        out,
    )
    check("calculator.exe exists in instance A downloads/", "calculator.exe" in downloads_a)
    check("calculator.exe does NOT exist in instance B downloads/", "calculator.exe" not in downloads_b)

    state_a = read_state(INSTANCE_A)
    state_b = read_state(INSTANCE_B)

    check("client_state.json A records calculator.exe", "calculator.exe" in state_a.get("apps", {}))
    check("client_state.json B does NOT record calculator.exe", "calculator.exe" not in state_b.get("apps", {}))


def validate_independent_downloads(client_a: ClientRunner, client_b: ClientRunner) -> None:
    section("CHECK 4 - Instance B downloads notes.exe independently")

    info("Instance B downloads notes.exe...")
    out = client_b.send(
        "download notes.exe",
        wait_for=["Download completed", "Download failed", "does not exist"],
        timeout=20,
    )
    time.sleep(1)

    downloads_a = list_downloads(INSTANCE_A)
    downloads_b = list_downloads(INSTANCE_B)

    info(f"Instance A downloads/: {downloads_a}")
    info(f"Instance B downloads/: {downloads_b}")

    check(
        "Download notes.exe succeeds on instance B",
        "Download completed" in out,
        out,
    )
    check("notes.exe exists in instance B downloads/", "notes.exe" in downloads_b)
    check("notes.exe does NOT exist in instance A downloads/", "notes.exe" not in downloads_a)

    state_a = read_state(INSTANCE_A)
    state_b = read_state(INSTANCE_B)

    check("client_state.json B records notes.exe", "notes.exe" in state_b.get("apps", {}))
    check("client_state.json A does NOT record notes.exe", "notes.exe" not in state_a.get("apps", {}))

    check("Instance A has only calculator.exe", "calculator.exe" in downloads_a and "notes.exe" not in downloads_a)
    check("Instance B has only notes.exe", "notes.exe" in downloads_b and "calculator.exe" not in downloads_b)


def validate_lock_isolation(client_a: ClientRunner, client_b: ClientRunner) -> None:
    section("CHECK 5 - Lock on instance A does NOT affect instance B")

    info("Instance A locks calculator.exe...")
    client_a.send("lock calculator.exe", timeout=3)
    time.sleep(0.5)

    locked_a = is_locked(INSTANCE_A, "calculator.exe")
    locked_b = is_locked(INSTANCE_B, "calculator.exe")

    check("calculator.exe.lock exists in downloads/ A", locked_a)
    check("calculator.exe.lock does NOT exist in downloads/ B", not locked_b)

    info("Instance A unlocks calculator.exe...")
    client_a.send("unlock calculator.exe", timeout=3)
    time.sleep(0.5)

    check("Lock removed on A", not is_locked(INSTANCE_A, "calculator.exe"))
    check("Instance B remains unaffected", not is_locked(INSTANCE_B, "calculator.exe"))


def validate_state_command(client_a: ClientRunner, client_b: ClientRunner) -> None:
    section("CHECK 6 - 'state' shows correct per-instance state")

    info("Instance A runs 'state'...")
    client_a.send("state", wait_for=["Installed state"], timeout=5)
    out_a = client_a.collect_for(1.0)

    info("Instance B runs 'state'...")
    client_b.send("state", wait_for=["Installed state"], timeout=5)
    out_b = client_b.collect_for(1.0)

    check("Output 'state' A contains correct client_id", CLIENT_ID_A in out_a, out_a)
    check("Output 'state' B contains correct client_id", CLIENT_ID_B in out_b, out_b)


def validate_pending_isolation(client_a: ClientRunner, client_b: ClientRunner) -> None:
    section("CHECK 7 - Pending updates isolated per instance")

    if not client_a.is_alive():
        check("Instance A is still active before pending test", False)
        return

    if not client_b.is_alive():
        check("Instance B is still active before pending test", False)
        return

    info("Instance A downloads game.exe...")
    out = client_a.send(
        "download game.exe",
        wait_for=["Download completed", "Download failed", "does not exist"],
        timeout=20,
    )
    time.sleep(0.5)

    if "Download completed" not in out:
        check("Download game.exe succeeds before pending test", False, out)
        return

    info("Instance A locks game.exe...")
    client_a.send("lock game.exe", timeout=3)
    time.sleep(0.5)

    check("game.exe installed on A", "game.exe" in list_downloads(INSTANCE_A))
    check("game.exe locked on A", is_locked(INSTANCE_A, "game.exe"))
    check("game.exe does NOT exist on B", "game.exe" not in list_downloads(INSTANCE_B))

    pending_a = list_pending(INSTANCE_A)
    pending_b = list_pending(INSTANCE_B)

    info(f"Pending A: {pending_a}")
    info(f"Pending B: {pending_b}")

    check(
        "instance B pending_updates/ does not contain instance A files",
        not any("game.exe" in f for f in pending_b),
    )


# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------

def print_summary() -> None:
    print(f"\n{'=' * 55}")
    print("TWO-INSTANCE VALIDATION SUMMARY")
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
        print(f"\n{PASS} All checks passed. Instance isolation works correctly.")
    else:
        print(f"\n{FAIL} {failed} checks failed.")

    print(f"{'=' * 55}")

    print("\nCreated directory structure:")
    for name in [INSTANCE_A, INSTANCE_B]:
        d = instance_dir(name)
        if d.exists():
            print(f"\n  {d.relative_to(PROJECT_ROOT)}/")
            for sub in ["downloads", "pending_updates", "data"]:
                sub_dir = d / sub
                if sub_dir.exists():
                    files = [f.name for f in sub_dir.iterdir() if f.is_file()]
                    files_str = ", ".join(files) if files else "(empty)"
                    print(f"    {sub}/ -> {files_str}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate two real client instances running simultaneously")
    parser.add_argument("--host", default="127.0.0.1", help="Server host")
    parser.add_argument("--port", type=int, default=9000, help="Server port")
    parser.add_argument(
        "--no-cleanup",
        action="store_true",
        help="Do not remove previous instance directories before the test",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    print("=" * 55)
    print("TWO SIMULTANEOUS CLIENT INSTANCE VALIDATION")
    print(f"Server: {args.host}:{args.port}")
    print("=" * 55)

    if not args.no_cleanup:
        print("\nCleaning up previous instances...")
        cleanup_instances()

    client_a = ClientRunner(INSTANCE_A, CLIENT_ID_A, args.host, args.port)
    client_b = ClientRunner(INSTANCE_B, CLIENT_ID_B, args.host, args.port)

    try:
        section("STARTING INSTANCES")

        info(f"Starting {INSTANCE_A}...")
        try:
            client_a.start()
            check(f"{INSTANCE_A} started and connected", client_a.is_alive())
        except Exception as exc:
            check(f"{INSTANCE_A} started and connected", False, str(exc))
            print(f"\n{FAIL} Could not start the first instance. Check that the server is running.")
            return

        info(f"Starting {INSTANCE_B}...")
        try:
            client_b.start()
            check(f"{INSTANCE_B} started and connected", client_b.is_alive())
        except Exception as exc:
            check(f"{INSTANCE_B} started and connected", False, str(exc))
            print(f"\n{FAIL} Could not start the second instance.")
            return

        time.sleep(1)

        validate_directory_isolation()
        validate_list_apps(client_a, client_b)
        validate_download_isolation(client_a, client_b)
        validate_independent_downloads(client_a, client_b)
        validate_lock_isolation(client_a, client_b)
        validate_state_command(client_a, client_b)
        validate_pending_isolation(client_a, client_b)

    finally:
        section("STOPPING INSTANCES")
        info(f"Stopping {INSTANCE_A}...")
        client_a.stop()
        info(f"Stopping {INSTANCE_B}...")
        client_b.stop()

        check(f"{INSTANCE_A} stopped", not client_a.is_alive())
        check(f"{INSTANCE_B} stopped", not client_b.is_alive())

        print_summary()

    failed_count = sum(1 for _, ok in _results if not ok)
    sys.exit(0 if failed_count == 0 else 1)


if __name__ == "__main__":
    main()