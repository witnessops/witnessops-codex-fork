#!/usr/bin/env python3
"""Build a clean Linux fork package and the input receipts for the codex-wops stager."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
RUST = ROOT / "codex-rs"
TARGET = "x86_64-unknown-linux-gnu"
BINARIES = {
    "codex": "codex-cli",
    "codex-code-mode-host": "codex-code-mode-host",
    "codex-exec-server": "codex-exec-server-cli",
    "codex-voice-host": "codex-voice-host",
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def record(path, provenance):
    return {"source": str(path), "sha256": digest(path), "provenance": provenance}


def write_json(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")


def git(*args):
    return subprocess.check_output(["git", "-C", ROOT, *args], text=True).strip()


def build(args):
    output = args.output.resolve()
    target_dir = args.target_dir.resolve()
    if output.is_relative_to(ROOT) or target_dir.is_relative_to(ROOT):
        raise ValueError(
            "Choose build and package directories outside the source checkout"
        )
    if git("status", "--porcelain", "--ignored", "--untracked-files=all"):
        raise ValueError("A clean checkout is required")
    head = git("rev-parse", "HEAD")
    toolchain = tomllib.loads((RUST / "rust-toolchain.toml").read_text())["toolchain"][
        "channel"
    ]
    version = tomllib.loads((RUST / "Cargo.toml").read_text())["workspace"]["package"][
        "version"
    ]
    compiler = subprocess.check_output(
        ["rustc", "-vV"], cwd=RUST, text=True
    ).splitlines()
    if f"release: {toolchain}" not in compiler or f"host: {TARGET}" not in compiler:
        raise ValueError(f"Expected Rust {toolchain} on {TARGET}")
    package_version = f"{version}+{head}"
    native = args.voice_native_build.resolve(strict=True)
    prefix = native / "prefix"
    bwrap = args.bwrap_bin.resolve(strict=True)
    rg = args.rg_bin.resolve(strict=True)
    licenses = {}
    for spec in args.license:
        key, sep, path = spec.partition("=")
        if not sep or not key or key in licenses or "/" in key or key in (".", ".."):
            raise ValueError("Expected distinct license names in NAME=FILE form")
        licenses[key] = record(Path(path).resolve(strict=True), "local-input")
    if not {"bubblewrap-copyright", "ripgrep-copyright"} <= licenses.keys():
        raise ValueError("Include bubblewrap-copyright and ripgrep-copyright")
    for path in [
        ROOT / "third_party/voice/NOTICE.md",
        *sorted((ROOT / "third_party/voice/licenses").iterdir()),
    ]:
        name = "voice-" + path.name
        if name in licenses:
            raise ValueError(f"License name reserved for native voice: {name}")
        licenses[name] = record(path, "local-input")
    output.mkdir(mode=0o700)
    sys.path.insert(0, str(ROOT / "third_party/voice"))
    from assemble_package import assemble
    from prepare_built_runtime import prepare_built

    status = output / "workspace-status"
    status.write_text(f"STABLE_GIT_COMMIT {head}\n", encoding="ascii")
    runtime = output / "voice-runtime"
    prepare_built(prefix, native / "built.json", status, TARGET, runtime)
    env = dict(
        os.environ,
        STABLE_GIT_COMMIT=head,
        CODEX_BUILD_COMMIT=head,
        CODEX_REPO_ROOT=str(ROOT),
        CARGO_TARGET_DIR=str(target_dir),
        CODEX_BWRAP_SHA256=digest(bwrap),
    )
    for key, path in (
        ("PKG_CONFIG_PATH", prefix / "lib/pkgconfig"),
        ("LD_LIBRARY_PATH", prefix / "lib"),
    ):
        env[key] = os.pathsep.join(filter(None, (str(path), env.get(key))))
    command = ["cargo", "build", "--release", "--locked", "--jobs", str(args.jobs)]
    if args.offline:
        command.append("--offline")
    for binary, crate in BINARIES.items():
        command.extend(["-p", crate, "--bin", binary])
    subprocess.run(command, cwd=RUST, env=env, check=True)
    binaries = {name: target_dir / "release" / name for name in BINARIES}
    stamp = subprocess.check_output(
        [binaries["codex-voice-host"], "--build-commit"], env=env, text=True
    )
    if stamp.strip() != head:
        raise ValueError("Built voice helper reports a different source commit")
    common = {
        "schema_version": 1,
        "source": str(ROOT),
        "head": head,
        "toolchain": toolchain,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "exit_code": 0,
    }
    build_record = output / "cargo-build.json"
    write_json(
        build_record,
        dict(
            common,
            command=command,
            target=str(target_dir),
            artifacts={str(path): digest(path) for path in binaries.values()},
        ),
    )
    base, package = output / "base", output / "package"
    subprocess.run(
        [
            sys.executable,
            "-B",
            ROOT / "scripts/build_codex_package.py",
            "--target",
            TARGET,
            "--package-version",
            package_version,
            "--strip",
            "none",
            "--entrypoint-bin",
            binaries["codex"],
            "--code-mode-host-bin",
            binaries["codex-code-mode-host"],
            "--exec-server-bin",
            binaries["codex-exec-server"],
            "--bwrap-bin",
            bwrap,
            "--rg-bin",
            rg,
            "--package-dir",
            base,
        ],
        check=True,
        env=env,
    )
    assemble(base, binaries["codex-voice-host"], TARGET, head, package, runtime=runtime)
    sources = {
        "bin/" + name: (path, "source-built")
        for name, path in binaries.items()
        if name != "codex-voice-host"
    }
    voice = "codex-resources/voice/"
    sources.update(
        {
            voice + "bin/codex-voice-host": (
                binaries["codex-voice-host"],
                "source-built",
            ),
            "codex-resources/bwrap": (bwrap, "local-input"),
            "codex-path/rg": (rg, "local-input"),
            "codex-package.json": (base / "codex-package.json", "generated-metadata"),
            voice + "manifest.json": (
                package / voice / "manifest.json",
                "generated-metadata",
            ),
        }
    )
    for path in runtime.rglob("*"):
        if path.is_file():
            sources[voice + path.relative_to(runtime).as_posix()] = (
                path,
                "generated-metadata"
                if path.name == "runtime.json"
                else "prepared-native-runtime",
            )
    if git("rev-parse", "HEAD") != head or git(
        "status", "--porcelain", "--ignored", "--untracked-files=all"
    ):
        raise ValueError("Source changed during packaging")
    write_json(
        output / "package-build.json",
        dict(
            common,
            finished_at=datetime.now(timezone.utc).isoformat(),
            target_triple=TARGET,
            cargo_lock_sha256=digest(RUST / "Cargo.lock"),
            package_dir=str(package),
            files={name: record(*item) for name, item in sources.items()},
            licenses=licenses,
            build_records=[{"path": str(build_record), "sha256": digest(build_record)}],
        ),
    )


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("output", "target-dir", "voice-native-build", "bwrap-bin", "rg-bin"):
        parser.add_argument("--" + flag, required=True, type=Path)
    parser.add_argument(
        "--license", action="append", required=True, metavar="NAME=FILE"
    )
    parser.add_argument("--jobs", type=int, choices=range(1, 13), default=8)
    parser.add_argument("--offline", action="store_true")
    try:
        build(parser.parse_args())
    except (ValueError, KeyError, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Build failed: {error}\n")
