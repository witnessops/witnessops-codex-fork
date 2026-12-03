# Build the WitnessOps Linux package

Use the `codex/port-0.173.0` source on x86-64 GNU/Linux. Use a clean primary checkout, Rust from `codex-rs/rust-toolchain.toml`, Python 3.12+, GCC, CMake, Make, pkg-config, ELF inspection tools, ALSA and D-Bus development files. Keep build outputs outside the checkout. The fork contains its pinned RMCP source and patch provenance in [third_party/PROVENANCE.json](../third_party/PROVENANCE.json).

## Build

Set `build_root` to a new private build directory on a volume with room for Cargo outputs. Set `archives` to a directory containing the eleven archives named in [the native voice source manifest](../third_party/voice/sources.json). The native build verifies the pinned archive hashes and compiles the audio dependencies into a private prefix.

```sh
python3 -B third_party/voice/build_native.py \
  --archives "$archives" --output "$build_root/native" \
  --cc "$(command -v gcc)" --cxx "$(command -v g++)" \
  --cmake "$(command -v cmake)" --make "$(command -v make)" \
  --pkg-config "$(command -v pkg-config)" --shell /bin/bash \
  --target x86_64-unknown-linux-gnu --jobs 8
```

Use the reviewed Linux bubblewrap and ripgrep binaries and their corresponding redistribution notices. Supply additional license files using repeated `--license NAME=FILE` arguments. Rusty V8 also accepts a verified archive and generated binding through `RUSTY_V8_ARCHIVE` and `RUSTY_V8_SRC_BINDING_PATH`. Populate Cargo's cache before passing the optional `--offline` flag.

```sh
python3 -B scripts/build_witnessops_linux.py \
  --voice-native-build "$build_root/native" --target-dir "$build_root/target" \
  --output "$build_root/bundle" --bwrap-bin "$bwrap" --rg-bin "$ripgrep" \
  --license "bubblewrap-copyright=$bwrap_notice" --license "ripgrep-copyright=$rg_notice"
python3 -B scripts/test_mcp_refresh_scopes.py "$build_root/bundle/package/bin/codex"
```

The resulting `bundle/package` contains the CLI, Code Mode host, exec server, Linux helpers, and voice runtime. The builder embeds the checkout revision in the CLI and voice host and records the source, lockfile, toolchain and executable hashes in `bundle/package-build.json` and its Cargo receipt. The voice package manifest binds the helper and libraries to the CLI.

## Stage and select on ops-laptop-03

Security CLI owns the stager and launcher. Set `security_cli` to its validated checkout and run the following from the fork root. Keep the package, its original inputs, and its build receipts available to the stager.

```sh
python3 -B "$security_cli/scripts/stage-codex-wops-native.py" \
  --source "$PWD" --voice-source-head "$(git rev-parse HEAD)" \
  --package-dir "$build_root/bundle/package" \
  --build-receipt "$build_root/bundle/package-build.json" \
  --output-root "$build_root/native-candidates"
```

Retain the returned candidate path and manifest SHA-256. For a private installation, bind that exact candidate and hash in a reviewed copy of the laptop router and its private selection file. Use the Security CLI installer's `--native --stage-only` with that router, its `--router-support` files and a private `--prefix`. Select the returned release inside that prefix with `--select-release`. Run its `bin/codex-wops --project codex-fork --doctor` and compare the reported executable hash to the staged manifest. Test the packaged MCP client against the loopback refresh fixture and the voice path using its prepared runtime.

Before switching the installed laptop launcher, retain the previous launcher release, router bytes and native-selection record. The Founder approves the exact installed switch after private verification. For rollback, restore the previous router and selection together, reselect the retained launcher release, and check its runtime version and SHA-256 with doctor. The [launcher guide](https://github.com/witnessops/witnessops-security-cli/blob/main/docs/commands/codex-wops.md) describes the coordinated installation on a sibling checkout.

## Use the fork

Start `codex-wops --project codex-fork` for normal development. The packaged CLI also accepts `--sovereign-read-head` in the admitted codex-ops checkout for the restricted Linux foreground reader. Its [client contract](../codex-rs/app-server-client/README.md#sovereign-read-head-callback-owner) describes the allowed tool and callback lifecycle.
