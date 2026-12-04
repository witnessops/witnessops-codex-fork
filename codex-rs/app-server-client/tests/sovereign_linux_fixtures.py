"""Run native Sovereign suites against this build in an isolated Linux namespace."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile


OWNER_CWD = "/home/karol/WitnessOps/WitnessOps/repos/witnessops-codex-ops"
RELEASE = "/target/release"
BINARIES = (
    "app-server-tests",
    "app-server-client-tests",
    "bwrap",
    "codex",
    "codex-app-server",
    "codex-code-mode-host",
    "codex-linux-sandbox",
)


def resolve_binary(argument):
    path = Path(argument)
    if not path.is_absolute():
        from python.runfiles import runfiles

        path = Path(runfiles.Create().Rlocation(argument))
    return path.resolve(strict=True)


def namespace(root, binaries):
    # A disposable rootless container provides loopback and permits the real
    # sandbox launcher to create its own nested namespaces for filesystem tests.
    uid, gid = os.getuid(), os.getgid()
    for alias in ("bin", "sbin", "lib", "lib64"):
        (root / alias).symlink_to("usr/" + alias)
    for path in (
        "etc",
        "dev",
        "proc",
        "sys",
        "run",
        "var",
        "home/test",
        "canaries",
        "tmp",
        "target/release/examples",
        OWNER_CWD.lstrip("/"),
    ):
        (root / path).mkdir(parents=True, exist_ok=True)
    command = [
        "/usr/bin/podman",
        "--remote=false",
        "run",
        "--rm",
        "--pull=never",
        "--network=none",
        "--read-only",
        "--read-only-tmpfs=false",
        "--userns=keep-id",
        f"--user={uid}:{gid}",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--http-proxy=false",
        "--umask=0077",
        "--tmpfs",
        "/tmp:rw,exec,mode=1777",
        "--workdir=/tmp",
        "--entrypoint=/usr/bin/env",
    ]
    for private in ("home/test", "canaries"):
        directory = root / private
        directory.chmod(0o700)
        command.extend(["--mount", f"type=bind,src={directory},dst=/{private},rw=true"])
    mounts = {"/usr": Path("/usr")}
    for path in ("/etc/ld.so.cache", "/etc/alternatives"):
        if Path(path).exists():
            mounts[path] = Path(path)
    mounts.update({f"{RELEASE}/{name}": source for name, source in binaries.items()})
    # The CLI exercises the same production entrypoint as the Cargo fs-helper example.
    mounts[f"{RELEASE}/examples/sovereign-fs-helper"] = binaries["codex"]
    for destination, source in mounts.items():
        command.extend(["--mount", f"type=bind,src={source},dst={destination},ro=true"])
    command.extend(["--rootfs", str(root), "-i"])
    with binaries["bwrap"].open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    environment = {
        "HOME": "/home/test",
        "PATH": "/usr/bin:/bin",
        "LANG": "C.UTF-8",
        "CARGO_TARGET_DIR": "/target",
        "CODEX_BWRAP_SHA256": digest,
        "RUST_MIN_STACK": "8388608",
        "WOPS_FS_CANARY_ROOT": "/canaries",
        "WOPS_TEST_OWNER_CWD_ISOLATED": "1",
        "WOPS_TEST_CODEX_BIN": f"{RELEASE}/codex",
        "WOPS_TEST_APP_SERVER_BIN": f"{RELEASE}/codex-app-server",
    }
    for key, value in environment.items():
        command.append(f"{key}={value}")
    return command


def run_suite(command, binary, test_filter, extra=()):
    print(f"Running {binary} {test_filter} {' '.join(extra)}", flush=True)
    completed = subprocess.run(
        [*command, *extra, f"{RELEASE}/{binary}", test_filter, "--test-threads=1"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    print(completed.stdout, flush=True)
    if completed.returncode:
        raise SystemExit(
            f"{binary} {test_filter} exited with status {completed.returncode}"
        )
    if not re.search(r"^test result: ok\. [1-9][0-9]* passed;", completed.stdout, re.M):
        raise SystemExit(f"No passing tests matched {binary} {test_filter}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in BINARIES:
        parser.add_argument("--" + name, required=True, type=resolve_binary)
    parser.add_argument("--server-filter", action="append", default=[])
    parser.add_argument("--client-filter", action="append", default=[])
    args = parser.parse_args()
    if not args.server_filter and not args.client_filter:
        parser.error("supply at least one test filter")
    binaries = {name: getattr(args, name.replace("-", "_")) for name in BINARIES}
    with tempfile.TemporaryDirectory(prefix="sovereign-linux-fixtures-") as root:
        command = namespace(Path(root), binaries)
        for test_filter in args.server_filter:
            run_suite(command, "app-server-tests", test_filter)
            if test_filter.endswith("sovereign_warm_resume_tests::"):
                run_suite(
                    command,
                    "app-server-tests",
                    test_filter + "descendant_cleanup::",
                    ("WOPS_DESCENDANT_SETSID=1",),
                )
        for test_filter in args.client_filter:
            run_suite(command, "app-server-client-tests", test_filter)


if __name__ == "__main__":
    main()
