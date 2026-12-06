#!/usr/bin/env python3
"""Exercise the actual installer with real Linux privilege and process boundaries.

No packages or browsers are installed. A bounded readiness handshake separates
real PowerShell startup from the shortened cleanup clock; sudo, process groups,
signals and file locks are real. The shared startup pool is virtual time: it is
charged only the injected scheduling delays, never real startup overhead, so the
outcome does not depend on runner load.
Run as a non-root user with passwordless sudo (the GitHub-hosted runner contract).
"""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import time
from types import SimpleNamespace
import unittest

WORKFLOWS = Path(__file__).resolve().parent

READINESS = r'''
PER_ATTEMPT_STARTUP_CAP = None
# Liveness only: bounds a worker that never signals readiness. Never debited.
STARTUP_LIVENESS_SECONDS = 20

def startup_remaining():
    return max(0, float((root / "startup-budget").read_text()))

def wait_for_ready(process, ready, scheduled_delay=0):
    # The pool is virtual time: it is charged the injected scheduling delay,
    # never real elapsed time, so runner load cannot change the attempt count.
    remaining = startup_remaining()
    allowance = remaining if PER_ATTEMPT_STARTUP_CAP is None else min(
        remaining, PER_ATTEMPT_STARTUP_CAP)
    charge = min(scheduled_delay, allowance)
    try:
        if scheduled_delay > allowance:
            print("::error::Fixture exhausted its shared startup budget.", flush=True)
            raise subprocess.TimeoutExpired(process.args, allowance)
        started = time.monotonic()
        while not ready.exists() and process.poll() is None:
            if time.monotonic() - started >= STARTUP_LIVENESS_SECONDS:
                print("::error::Fixture worker missed its readiness liveness bound.", flush=True)
                raise subprocess.TimeoutExpired(process.args, STARTUP_LIVENESS_SECONDS)
            time.sleep(0.01)
        if not ready.exists():
            raise RuntimeError("Fixture worker exited before its readiness handshake")
    finally:
        (root / "startup-budget").write_text(str(max(0, remaining - charge)))
'''

CLOCK = r'''
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import time
import uuid

WAIT_FOR_READY = True
root = Path(__file__).resolve().parent
original_popen = subprocess.Popen

def trace(event):
    with (root / "clock-events").open("a") as log:
        log.write(json.dumps({"event": event, "time": time.monotonic(),
                              "startup_remaining": startup_remaining()}) + "\n")

class ReadyProcess(original_popen):
    def __init__(self, *args, **kwargs):
        self.fixture_attempt = kwargs.get("start_new_session", False)
        if self.fixture_attempt:
            self.ready = root / f"ready-{uuid.uuid4().hex}"
            delay = root / "delay-startup"
            self.scheduled_delay = float(delay.read_text()) if delay.exists() else 0
            not_before = time.monotonic() + self.scheduled_delay if delay.exists() else 0
            kwargs["env"] = dict(kwargs.get("env") or os.environ,
                                 PLAYWRIGHT_FIXTURE_READY=str(self.ready),
                                 PLAYWRIGHT_FIXTURE_NOT_BEFORE=str(not_before))
        super().__init__(*args, **kwargs)

    def wait(self, timeout=None):
        if self.fixture_attempt and timeout is not None:
            trace("startup")
            if WAIT_FOR_READY:
                wait_for_ready(self, self.ready, self.scheduled_delay)
                trace("armed")
            else:
                trace("unarmed")
        return super().wait(timeout=timeout)

subprocess.Popen = ReadyProcess
sys.argv = [sys.argv[1], "2", "0.3", *sys.argv[2:]]
try:
    runpy.run_path(sys.argv[0], run_name="__main__")
finally:
    trace("finished")
'''

ORIGINAL_TIMEOUT = r'''
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import uuid

assert sys.argv[1:3] == ["--kill-after=10s", "120s"]
root = Path(__file__).resolve().parent
ready = root / f"original-ready-{uuid.uuid4().hex}"
process = subprocess.Popen(
    ["/usr/bin/timeout", "--kill-after=0.3s", f"{STARTUP_LIVENESS_SECONDS + 2}s", *sys.argv[3:]],
    env=dict(os.environ, PLAYWRIGHT_FIXTURE_READY=str(ready)), start_new_session=True,
)
try:
    wait_for_ready(process, ready)
    # Keep real GNU timeout and its original unprivileged signal boundary.
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        os.kill(process.pid, signal.SIGALRM)
except subprocess.TimeoutExpired:
    if process.poll() is None:
        os.kill(process.pid, signal.SIGALRM)
sys.exit(process.wait(timeout=3))
'''

WORKER = r'''
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

root = Path(__file__).resolve().parent.parent
def ready():
    Path(os.environ["PLAYWRIGHT_FIXTURE_READY"]).touch()

if sys.argv[1] == "--hold":
    lock = open(root / "lock", "a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    owner = {
        "pid": os.getpid(), "uid": os.geteuid(), "group": os.getpgrp(),
    }
    with (root / "owners").open("a") as log:
        log.write(json.dumps(owner) + "\n")
    (root / "owner").write_text(json.dumps(owner))
    while True:
        signal.pause()

# The scheduling gate overlaps PowerShell startup instead of adding to it.
time.sleep(max(0, float(os.environ.get("PLAYWRIGHT_FIXTURE_NOT_BEFORE", "0")) - time.monotonic()))
mode = (root / "mode").read_text()
arguments = sys.argv[1:]
with (root / "calls").open("a") as log:
    log.write(json.dumps({"uid": os.geteuid(), "args": arguments}) + "\n")
count = len((root / "calls").read_text().splitlines())
if mode == "fail":
    ready()
    sys.exit(7)
if mode == "retry" and count == 1:
    ready()
    sys.exit(8)
lock = open(root / "lock", "a")
try:
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    ready()
    print("fixture: previous privileged installer still owns the lock; inner apt exit 100", flush=True)
    sys.exit(1)  # Playwright maps the apt failure to wrapper exit 1.
fcntl.flock(lock, fcntl.LOCK_UN)
if mode in ("hang", "exit-with-child", "exit-with-escaped-child", "exhaust") and (
        count == 1 or mode == "exhaust"):
    command = [sys.executable, __file__, "--hold"]
    if os.geteuid() != 0:
        command = [SUDO, "-n", "--", *command]
    (root / "owner").unlink(missing_ok=True)
    subprocess.Popen(
        command, start_new_session=mode == "exit-with-escaped-child",
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 5
    while not (root / "owner").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("privileged lock holder did not become ready")
        time.sleep(0.01)
    ready()
    if mode in ("exit-with-child", "exit-with-escaped-child"):
        sys.exit(9)
    while True:
        signal.pause()
ready()
'''


class ReadinessBudgetTests(unittest.TestCase):
    def test_scheduling_delays_draw_from_one_finite_pool_without_refilling(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "startup-budget").write_text("15")
            clock = SimpleNamespace(now=0.0)

            def advance(seconds):
                clock.now += seconds

            namespace = {
                "root": root, "subprocess": subprocess,
                "time": SimpleNamespace(monotonic=lambda: clock.now, sleep=advance),
            }
            exec(READINESS, namespace)
            process = SimpleNamespace(args=["fixture"], poll=lambda: None)
            for delay in (6, 6):
                started = clock.now
                # Real startup overhead on top of the scheduled delay is not charged.
                ready = SimpleNamespace(exists=lambda: clock.now >= started + delay + 4)
                namespace["wait_for_ready"](process, ready, delay)
            self.assertEqual(3, namespace["startup_remaining"]())
            with self.assertRaises(subprocess.TimeoutExpired):
                namespace["wait_for_ready"](process, SimpleNamespace(exists=lambda: False), 6)
            self.assertEqual(0, namespace["startup_remaining"]())
            stopped = clock.now
            with self.assertRaises(subprocess.TimeoutExpired):
                namespace["wait_for_ready"](process, SimpleNamespace(exists=lambda: False), 6)
            self.assertEqual(stopped, clock.now, "A retry must not refill the consumed startup pool")

    def test_real_startup_overhead_never_drains_the_pool(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "startup-budget").write_text("15")
            clock = SimpleNamespace(now=0.0)

            def advance(seconds):
                clock.now += seconds

            namespace = {
                "root": root, "subprocess": subprocess,
                "time": SimpleNamespace(monotonic=lambda: clock.now, sleep=advance),
            }
            exec(READINESS, namespace)
            process = SimpleNamespace(args=["fixture"], poll=lambda: None)
            for _ in range(3):
                started = clock.now
                ready = SimpleNamespace(exists=lambda: clock.now >= started + 16)
                namespace["wait_for_ready"](process, ready)
            self.assertEqual(15, namespace["startup_remaining"]())
            started = clock.now
            with self.assertRaises(subprocess.TimeoutExpired):
                namespace["wait_for_ready"](process, SimpleNamespace(exists=lambda: False))
            self.assertAlmostEqual(namespace["STARTUP_LIVENESS_SECONDS"], clock.now - started, delta=0.03)
            self.assertEqual(15, namespace["startup_remaining"](),
                             "A liveness miss is not a scheduling delay and is never charged")


class PrivilegedInstallerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if sys.platform != "linux" or os.geteuid() == 0:
            raise AssertionError("Run the privilege regression on Linux as a non-root sudo user")
        cls.sudo = shutil.which("sudo")
        cls.pwsh = shutil.which("pwsh")
        if cls.sudo is None or cls.pwsh is None:
            raise AssertionError("sudo and pwsh are required; do not skip the privilege regression")
        subprocess.run([cls.sudo, "-n", "true"], check=True, timeout=10)

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="playwright-owner-")
        self.root = Path(self.temporary.name)
        self.root.chmod(0o777)
        self.addCleanup(self.cleanup)
        for name in ("install-playwright-browsers.sh", "run-playwright-install.py",
                     "playwright_apt_mirrors.py"):
            shutil.copyfile(WORKFLOWS / name, self.root / name)
        script = self.root / "test/lattice.explorer.uitests/bin/Release/net10.0/playwright.ps1"
        script.parent.mkdir(parents=True)
        self.tools = self.root / "bin"
        self.tools.mkdir()
        for name in ("calls", "clock-events", "lock", "owner", "owners"):
            path = self.root / name
            path.touch()
            path.chmod(0o666)
        (self.root / "owner").unlink()
        self.write_tool("worker", f"#!{sys.executable}\nSUDO = {self.sudo!r}\n" + WORKER)
        (self.root / "clock.py").write_text(READINESS + CLOCK)
        (self.root / "original-timeout.py").write_text(READINESS + ORIGINAL_TIMEOUT)
        script.write_text(
            f"& '{self.tools / 'worker'}' @args\nexit $LASTEXITCODE\n",
            encoding="utf-8",
        )
        self.write_tool("pwsh", f'''#!/bin/bash
            export PLAYWRIGHT_FIXTURE_READY="${{PLAYWRIGHT_FIXTURE_READY:-{self.root / 'original-ready'}}}"
            exec "{self.pwsh}" -NoProfile -NonInteractive "$@"
        ''')
        # sudo's secure_path intentionally does not inherit the fixture PATH.
        # Resolve the clock shim before elevation, but use real sudo for the exec.
        self.write_tool("sudo", f"""\
            #!/bin/bash
            [ "$1" = --non-interactive ] && [ "$2" = -- ] && [ "$3" = python3 ] || exit 96
            shift 3
            exec "{self.sudo}" -n -- "{self.tools / 'python3'}" "$@"
        """)
        self.write_tool("python3", f"""\
            #!/bin/bash
            [ "$2" = 120 ] && [ "$3" = 10 ] || exit 95
            script="$1"
            shift 3
            export APT_CONFIG="{self.root / 'apt.conf'}"
            exec "{sys.executable}" "{self.root / 'clock.py'}" "$script" "$@"
        """)
        self.write_tool("timeout", f"""\
            #!/bin/bash
            [ "$1" = --kill-after=10s ] && [ "$2" = 120s ] || exit 97
            exec "{sys.executable}" "{self.root / 'original-timeout.py'}" "$@"
        """)
        self.write_tool("sleep", "#!/bin/bash\nexit 0\n")
        self.env = dict(os.environ, PATH=f"{self.tools}:{os.environ['PATH']}")
        (self.root / "apt.conf.d").mkdir()
        (self.root / "mirrors.txt").write_text(
            "".join(f"http://mirror-{i}.invalid/ubuntu/\tpriority:{i}\n" for i in (1, 2, 3))
        )
        (self.root / "sources.list").write_text(
            f"deb mirror+file:{self.root / 'mirrors.txt'} noble main\n"
        )
        (self.root / "apt.conf").write_text(
            f'Dir::Etc "{self.root}";\nDir::Etc::main "-";\n'
            'Dir::Etc::parts "apt.conf.d";\nDir::Etc::sourcelist "sources.list";\n'
            'Dir::Etc::sourceparts "apt.conf.d";\n'
        )

    def write_tool(self, name, body):
        path = self.tools / name
        path.write_text(textwrap.dedent(body), encoding="utf-8", newline="\n")
        path.chmod(0o755)

    def cleanup(self):
        # Only fixture PIDs, never a package-manager name, lock path or process scan.
        for owner in (self.root / "owners").read_text().splitlines():
            pid = json.loads(owner)["pid"]
            try:
                command = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
            except FileNotFoundError:
                continue
            if os.fsencode(self.tools / "worker") in command and b"--hold" in command:
                subprocess.run([self.sudo, "-n", "kill", "-KILL", str(pid)],
                               check=True, timeout=10)
        self.temporary.cleanup()

    def install(self, mode, cache="true", *browsers):
        (self.root / "mode").write_text(mode)
        # Pool the existing three five-second startup allowances, never refill
        # on retry. Only injected scheduling delays are charged (virtual time),
        # so the attempt count is independent of runner load. The unchanged
        # outer watchdog still bounds the whole helper.
        budget = self.root / "startup-budget"
        budget.write_text(str(getattr(self, "startup_budget", 3 * 5)))
        budget.chmod(0o666)
        return subprocess.run(
            ["bash", str(self.root / "install-playwright-browsers.sh"), cache,
             *(browsers or ("chromium",))],
            # At most 15 seconds of startup plus three two-second/.3 phases.
            cwd=self.root, env=self.env, text=True, capture_output=True, timeout=30,
        )

    def calls(self):
        return [json.loads(line) for line in (self.root / "calls").read_text().splitlines()]

    def assert_owner_reaped(self):
        owners = (self.root / "owners").read_text().splitlines()
        self.assertGreater(len(owners), 0)
        for line in owners:
            owner = json.loads(line)
            self.assertEqual(0, owner["uid"], owner)
            self.assertFalse(Path(f"/proc/{owner['pid']}").exists(), owner)
        import fcntl
        with (self.root / "lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_timeout_reaps_privileged_term_ignoring_descendant_before_retry(self):
        result = self.install("hang")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(2, len(self.calls()), result.stdout)
        self.assertIn("exit code 137", result.stdout)
        self.assertIn("Killing remaining installer processes", result.stdout)
        self.assert_owner_reaped()

    def test_cleanup_does_not_signal_unrelated_privileged_process(self):
        (self.root / "delay-startup").write_text(str(getattr(self, "startup_delay", 3)))
        marker = self.root / "unrelated"
        sentinel = subprocess.Popen([
            self.sudo, "-n", "--", sys.executable, "-c",
            "import os, pathlib, signal, sys; "
            "pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); signal.pause()",
            str(marker),
        ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 5
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(marker.exists(), "Unrelated privileged sentinel did not start")
            pid = marker.read_text()
            result = self.install("hang")
            self.assertEqual(0, result.returncode, result.stdout + result.stderr)
            subprocess.run([self.sudo, "-n", "kill", "-0", pid], check=True, timeout=5)
            self.assert_owner_reaped()
            events = [json.loads(line) for line in (self.root / "clock-events").read_text().splitlines()]
            self.assertEqual(["startup", "armed", "finished", "startup", "armed", "finished"],
                             [event["event"] for event in events], events)
            self.assertGreater(events[1]["time"] - events[0]["time"], 2, events)
            self.assertGreaterEqual(events[2]["time"] - events[1]["time"], 2, events)
            remaining = [event["startup_remaining"] for event in events]
            self.assertEqual(15, remaining[0], events)
            self.assertTrue(all(0 <= after <= before
                                for before, after in zip(remaining, remaining[1:])), events)
            self.assertIn("exceeded 2 seconds", result.stdout)
            self.assertIn("exit code 137", result.stdout)
            print(f"Sentinel startup={events[1]['time'] - events[0]['time']:.3f}s; "
                  f"armed execution/cleanup={events[2]['time'] - events[1]['time']:.3f}s.")
        finally:
            if marker.exists():
                subprocess.run([self.sudo, "-n", "kill", "-KILL", marker.read_text()],
                               check=True, timeout=5)
            sentinel.wait(timeout=5)

    def test_six_second_startups_share_existing_total_budget_without_wasting_a_retry(self):
        self.startup_delay = 6
        self.test_cleanup_does_not_signal_unrelated_privileged_process()

    def test_old_five_second_partition_mutation_is_rejected_by_six_second_startups(self):
        clock = self.root / "clock.py"
        source = clock.read_text()
        partition = "PER_ATTEMPT_STARTUP_CAP = None"
        self.assertEqual(1, source.count(partition))
        clock.write_text(source.replace(partition, "PER_ATTEMPT_STARTUP_CAP = 5"))
        with self.assertRaisesRegex(AssertionError, r"0 != (124|137)") as caught:
            self.test_six_second_startups_share_existing_total_budget_without_wasting_a_retry()
        self.assertEqual(3, len(re.findall(r"failed with exit code (?:124|137)", str(caught.exception))))
        self.assertEqual(0, len(self.calls()))
        print("Old five-second partitions: three readiness timeouts before any worker call (caught).")

    def test_startup_budget_exhaustion_is_fatal_and_never_refilled_on_retry(self):
        self.startup_budget = 0.1
        (self.root / "delay-startup").write_text("3")
        result = self.install("hang")
        self.assertIn(result.returncode, (124, 137), result.stdout + result.stderr)
        self.assertEqual(3, result.stdout.count("Fixture exhausted its shared startup budget."))
        self.assertEqual(0, len(self.calls()))
        self.assertEqual(0, float((self.root / "startup-budget").read_text()))
        events = [json.loads(line) for line in (self.root / "clock-events").read_text().splitlines()]
        self.assertEqual(["startup", "finished"] * 3, [event["event"] for event in events])
        self.assertEqual(0, events[2]["startup_remaining"], events)

    def test_unsynchronised_clock_mutation_catches_slow_worker_startup(self):
        clock = self.root / "clock.py"
        source = clock.read_text()
        self.assertEqual(1, source.count("WAIT_FOR_READY = True"))
        clock.write_text(source.replace("WAIT_FOR_READY = True", "WAIT_FOR_READY = False"))
        with self.assertRaisesRegex(AssertionError, r"0 != (124|137)") as caught:
            self.test_cleanup_does_not_signal_unrelated_privileged_process()
        self.assertIn("failed after three bounded attempts", str(caught.exception))
        exits = re.findall(r"failed with exit code (\d+)", str(caught.exception))
        self.assertEqual(3, len(exits))
        self.assertTrue(all(code in ("124", "137") for code in exits), exits)
        self.assertEqual(0, len(self.calls()))
        print(f"Unsynchronised clock: {'/'.join(exits)} before any worker call (caught).")

    def test_worker_exit_without_readiness_fails_instead_of_certifying_cleanup(self):
        worker = self.tools / "worker"
        source = worker.read_text()
        handshake = 'Path(os.environ["PLAYWRIGHT_FIXTURE_READY"]).touch()'
        self.assertEqual(1, source.count(handshake))
        worker.write_text(source.replace(handshake, "pass"))
        result = self.install("pass")
        self.assertNotEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(3, len(self.calls()), result.stdout + result.stderr)
        self.assertIn("Fixture worker exited before its readiness handshake", result.stderr)

    def test_exited_parent_cannot_leave_its_privileged_descendant_for_next_attempt(self):
        result = self.install("exit-with-child")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(2, len(self.calls()), result.stdout)
        self.assertIn("exit code 9", result.stdout)
        self.assert_owner_reaped()

    def test_exited_parent_cannot_leave_a_privileged_setsid_descendant_for_next_attempt(self):
        result = self.install("exit-with-escaped-child")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual(2, len(self.calls()), result.stdout)
        self.assertIn("exit code 9", result.stdout)
        self.assert_owner_reaped()
        owner = json.loads((self.root / "owner").read_text())
        self.assertEqual(owner["pid"], owner["group"], "Probe must actually call setsid")

    def test_group_only_cleanup_mutation_is_rejected_by_the_setsid_regression(self):
        runner = self.root / "run-playwright-install.py"
        source = runner.read_text()
        self.assertEqual(1, source.count("for child in children:"))
        self.assertEqual(1, source.count("os.waitpid(-1,"))
        runner.write_text(source.replace(
            "for child in children:", "for child in ():",
        ).replace("os.waitpid(-1,", "os.waitpid(-process.pid,"))
        result = self.install("exit-with-escaped-child")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertEqual(3, len(self.calls()), result.stdout)
        self.assertIn("exit code 9", result.stdout)
        self.assertEqual(2, result.stdout.count("failed with exit code 1."))
        self.assertIn("still owns the lock", result.stdout)
        owner = json.loads((self.root / "owner").read_text())
        self.assertEqual(0, owner["uid"])
        self.assertEqual(owner["pid"], owner["group"])
        self.assertTrue(Path(f"/proc/{owner['pid']}").exists(), owner)
        print("Group-only supervisor: setsid owner survives, wrapper exits 9/1/1 (caught).")

    def test_timeout_exhaustion_cleans_every_attempt_and_preserves_failure(self):
        result = self.install("exhaust")
        self.assertEqual(137, result.returncode, result.stdout + result.stderr)
        self.assertEqual(3, len(self.calls()), result.stdout)
        self.assertIn("failed after three bounded attempts", result.stdout)
        self.assert_owner_reaped()

    def test_success_and_cache_miss_keep_downloads_unprivileged_and_selection_intact(self):
        result = self.install("pass", "", "chromium", "firefox", "webkit")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual([
            {"uid": 0, "args": ["install-deps", "chromium", "firefox", "webkit"]},
            {"uid": os.geteuid(), "args": ["install", "chromium", "firefox", "webkit"]},
        ], self.calls())

    def test_an_image_with_baked_dependencies_skips_only_their_privileged_install(self):
        self.env["LATTICE_PLAYWRIGHT_SYSTEM_DEPS"] = "chromium"
        result = self.install("pass", "", "chromium")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("skipping install-deps", result.stdout)
        self.assertEqual([{"uid": os.geteuid(), "args": ["install", "chromium"]}], self.calls())

        (self.root / "calls").write_text("")
        result = self.install("pass", "", "chromium", "firefox")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual([
            {"uid": 0, "args": ["install-deps", "chromium", "firefox"]},
            {"uid": os.geteuid(), "args": ["install", "chromium", "firefox"]},
        ], self.calls(), "a browser the image does not name still gets its dependencies")

        (self.root / "calls").write_text("")
        self.env["LATTICE_PLAYWRIGHT_SYSTEM_DEPS"] = "chromium-headless"
        result = self.install("pass", "true", "chromium")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual([{"uid": 0, "args": ["install-deps", "chromium"]}], self.calls(),
                         "a name is matched whole, never as a prefix")

    def test_non_timeout_failure_exhausts_without_download_and_preserves_exit(self):
        result = self.install("fail", "false")
        self.assertEqual(7, result.returncode, result.stdout + result.stderr)
        self.assertEqual(3, len(self.calls()), result.stdout)
        self.assertTrue(all(call["args"] == ["install-deps", "chromium"] for call in self.calls()))
        self.assertIn("::error::", result.stdout)

    def test_original_unprivileged_timeout_is_rejected_by_the_lock_regression(self):
        installer = self.root / "install-playwright-browsers.sh"
        source = installer.read_text()
        invocation = 'if "${command[@]}"; then'
        self.assertEqual(1, source.count(invocation))
        installer.write_text(source.replace(
            invocation,
            'if timeout --kill-after=10s 120s pwsh "$script" "$@"; then',
        ))
        result = self.install("hang")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertEqual(3, len(self.calls()), result.stdout)
        self.assertIn("exit code 124", result.stdout)
        self.assertEqual(2, result.stdout.count("failed with exit code 1."))
        self.assertIn("still owns the lock", result.stdout)
        self.assertIn("inner apt exit 100", result.stdout)
        owner = json.loads((self.root / "owner").read_text())
        self.assertEqual(0, owner["uid"])
        self.assertTrue(Path(f"/proc/{owner['pid']}").exists(), owner)
        print("Original helper wrapper exits: 124/1/1; inner apt failures: 100/100 (caught).")

    def test_native_regression_is_ungated_in_lightweight_ci(self):
        workflow = (WORKFLOWS / "ci.yml").read_text()
        match = re.search(
            r"      - name: Self-test privileged Playwright installer cleanup\n(.*?)(?=      - |\Z)",
            workflow, re.DOTALL,
        )
        self.assertIsNotNone(match, "Native privilege regression is not wired to CI")
        self.assertNotIn("if:", match[1])
        self.assertIn("run: python3 .github/workflows/playwright-install-selftest.py", match[1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
