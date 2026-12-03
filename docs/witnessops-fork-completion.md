# WitnessOps fork completion plan

Ship one Linux package that a clean checkout can build and that the installed
`codex-wops` launcher on `ops-laptop-03` can select, verify and roll back.
Start from `codex/port-0.173.0` at
`6ecffbc9eb4c97f4abe3bf3cf47c97e895dfd107`. Keep the 0.173.0 base and
backport the two Guardian changes individually.

## Phase goals

### Phase 1. Reproduce the Keycloak fix

Track the reviewed RMCP change and both Cargo and Bazel locks in the fork. Build
in a fresh checkout with the laptop's private patch directory inaccessible.

**Acceptance.** Run two loopback OAuth fixtures against the packaged executable.
Capture the refresh request scopes in each case. It must omit `offline_access`
when never granted and retain it when granted. Both cases must list tools using
the renewed token.

### Phase 2. Package native voice

Build the CLI and voice host from the same commit, bundle the private Linux
audio libraries and plugins, and bind their hashes in the Security CLI stager
and laptop router.

**Acceptance.** The staged package initializes the helper, negotiates a local
WebRTC connection and rejects a helper from a different build. In an attended
session on the target laptop, verify microphone pickup, audible output and clean
shutdown.

### Phase 3. Recover interrupted callbacks

In the fork, persist the original callback obligation before dispatch and the
cleanup outcome before acknowledgement. Reconcile only the original attempt on
restart.

**Acceptance.** Exercise six real process-kill cases, covering client, server
and both together at dispatch and acknowledgement. Check at-most-once execution,
harmless duplicate acknowledgements and isolation from a replacement turn.
Recovery must report unresolved cleanup when evidence is insufficient.

### Phase 4. Backport Guardian routing fixes

Apply the duplicate-description and unrelated-channel fixes while preserving
route validation.

**Acceptance.** Run three focused regressions. A valid route uses the last
duplicate description. A description for an unrelated channel leaves that
channel untouched and the valid route runs. A genuinely invalid route still
fails.

### Phase 5. Restore required PR checks

In the fork, enable the required workflows and supply the fixtures needed to
exercise the fork's regressions. Repair any runner, advisory or platform
failures they expose.

**Acceptance.** On the final candidate commit, record successful hosted runs for
Bazel, Rust, SDK, cargo-deny, codespell, blob-size policy and repository checks.
Prove a missing, skipped, cancelled or failed required result blocks the
aggregate check.

### Phase 6. Verify installation and rollback

Document the build, install, version, owner-mode and rollback paths. Use the
Security CLI installer and a private copy of the router to exercise a fresh
installation. Preserve the previous launcher release, router and runtime
selection as one recoverable combination.

**Acceptance.** Run the private launcher and verify its selected executable path
and SHA-256 against the candidate. Roll back and verify the previous executable
the same way. After Founder approval for the exact laptop switch, repeat the
installed checks and record the attended voice result.

## Execution order

1. Start phases 1 and 5 together. Run the existing installed binary through the
   OAuth fixtures as a baseline, then repeat against the cleanly built candidate.
2. Work on phases 2, 3 and 4 independently. Run the focused tests as each change
   lands. The physical audio check can wait for the candidate installation.
3. Pin the combined fork commit. Build one package from a fresh checkout,
   record its manifest SHA-256, and use that package for OAuth, voice and
   private launcher acceptance. Record the stager and router revisions or
   content hashes alongside it.
4. Run the hosted checks on that same commit with authorization for publication
   and CI. The private installation and rollback rehearsal can proceed while
   those checks run. A source change creates a new candidate and requires a
   new build and matching evidence.
5. Present the exact release, hashes and rollback destination for the laptop
   switch. With Founder approval, switch, run the launcher through its normal
   entry point, complete the attended checks and record the result.

## Completion record

Keep the full fork commit, package manifest SHA-256, CLI and voice-host hashes,
stager and router identities, PR head and tested merge commit, required PR run
links and conclusions, and the
private rollback result together. Record the actual installed launcher and
selected executable paths, the observed executable hash, and the operator's
audio observations. Each phase stays open until its acceptance evidence is
attached to the candidate being delivered.

The cross-component ownership review used local `MANIFESTO.md` and
`ARCHITECTURE.md` matching Sovereign docs commit
`61bcf31c1de8ac7169a6b0bb9a629be35a1a7673`. The current local
`SOUL.md` was read separately and differs from that revision.
