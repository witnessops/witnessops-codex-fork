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
  --output-root "$build_root/native-candidates" > "$build_root/native-stage.json"
```

### Rehearse selection and rollback in a private prefix

Use Bash and `jq`. Set `installer` to the retained **0.3.1** `scripts/install-codex-wops.py` with its matching `bin/` source tree. The 0.3.1 installer used on this laptop has SHA-256 `c381f1ae1682242528442b4b6f4f9afd9135aeb200c9cbc6f6481c82aa95078a`. The current Security CLI checkout supplies the stager. Its [launcher guide](https://github.com/witnessops/witnessops-security-cli/blob/main/docs/commands/codex-wops.md) describes the installer and router handoff.

Set `private` to a new operator-owned directory containing the private `laptop` wrapper, `laptop.py`, `ROUTES.json` and `selection.json`. Use canonical absolute paths. The executable wrapper must call this private `laptop.py`. Start with the previous reviewed router and selection, with `NATIVE_SELECTION` pointing to `$private/selection.json` and `NATIVE_ROOT` pointing to the previous candidate's parent. Preserve the wrapper and registry throughout the rehearsal.

Set `admitted_router` to a separately prepared, reviewed copy of the voice-capable router. Its `NATIVE_ROOT` must match the new candidate's parent, its `NATIVE_SELECTION` must point to the same private selection file, and `NATIVE_VOICE_BUILDS` must map the exact staged manifest SHA-256 to its full fork commit. An empty admission map refuses the package. Keep this review copy with the candidate.

```bash
set -euo pipefail
umask 077
prefix="$private/prefix"
entry="$prefix/bin/codex-wops"
install_launcher() { /usr/bin/python3 -IB "$installer" --prefix "$prefix" "$@"; }
stage_launcher() {
  install_launcher --native --stage-only --router "$private/laptop" \
    --router-support "$private/laptop.py" --router-support "$private/ROUTES.json"
}
readback() {
  "$entry" --project codex-fork --doctor > "$private/$1-doctor.json"
  "$private/laptop" codex codex-fork --dry-run --codex-wops-runtime > "$private/$1-route.json"
  jq -e -s 'def identity: .launch | {executable, runtime_sha256, candidate_manifest_sha256};
    (.[0] | identity) == (.[1] | identity)' "$private/$1-"{doctor,route}.json >/dev/null
}

previous=$(stage_launcher | jq -er 'select(.activated == false) | .release')
install_launcher --select-release "$previous"
readback previous
cp -p "$private/laptop.py" "$private/previous-laptop.py"
cp -p "$private/selection.json" "$private/previous-selection.json"
```

In the same shell, select the candidate, compare both readbacks with the staged manifest, then restore the previous private pair. The exit trap also runs rollback if a check fails.

```bash
candidate=$(jq -er '.candidate' "$build_root/native-stage.json")
digest=$(jq -er '.manifest_sha256' "$build_root/native-stage.json")
test "$(sha256sum "$candidate/manifest.json" | cut -d' ' -f1)" = "$digest"
binary="$candidate/runtime/bin/codex"
runtime_hash=$(jq -er '.files["runtime/bin/codex"]' "$candidate/manifest.json")
rollback() {
  cp -p "$private/previous-laptop.py" "$private/laptop.py"
  cp -p "$private/previous-selection.json" "$private/selection.json"
  install_launcher --select-release "$previous"
  readback rollback
  cmp <(jq -S '.launch | {executable, runtime_sha256, candidate_manifest_sha256}' "$private/previous-doctor.json") \
      <(jq -S '.launch | {executable, runtime_sha256, candidate_manifest_sha256}' "$private/rollback-doctor.json")
}
trap rollback EXIT
install -m 600 "$admitted_router" "$private/laptop.py"
jq -n --arg name "${candidate##*/}" --arg sha "$digest" \
  '{schema_version: 1, candidate: $name, manifest_sha256: $sha}' > "$private/next-selection.json"
mv "$private/next-selection.json" "$private/selection.json"
next=$(stage_launcher | jq -er 'select(.activated == false) | .release')
test "$(readlink -f "$entry")" = "$previous/codex-wops"
install_launcher --select-release "$next"
readback candidate
jq -e --arg exe "$binary" --arg runtime "$runtime_hash" --arg manifest "$digest" \
  '.launch | .executable == $exe and .runtime_sha256 == $runtime and .candidate_manifest_sha256 == $manifest' \
  "$private/candidate-doctor.json"
trap - EXIT
rollback
```

Test the packaged CLI with the loopback OAuth fixture and the prepared voice runtime. Keep both retained launcher releases, their manifests, the router and selection pairs, and the doctor and route readbacks. Switching the installed laptop requires the Founder's GO for its exact candidate, router, native selection and launcher. Stage that launcher against the installed router paths during the authorized switch. Its manifest binds those paths and file hashes.

## Use the fork

Start `codex-wops --project codex-fork` for normal development. The packaged CLI also accepts `--sovereign-read-head` in the admitted codex-ops checkout for the restricted Linux foreground reader. Its [client contract](../codex-rs/app-server-client/README.md#sovereign-read-head-callback-owner) describes the allowed tool and callback lifecycle.

For the approved attended voice check, run the installed launcher's doctor first and record its selected executable and hash. Open the same launcher interactively and enter `/voice`. Speak a short phrase and confirm the session received it. Listen for an audible reply from the selected output device. Enter `/voice stop`, confirm the session closes and the helper exits, and record the operator's observations. A hosted voice session needs authorization to use the account and send microphone audio.
