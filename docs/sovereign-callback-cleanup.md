# Sovereign callback cleanup acknowledgement

This protocol is implemented by the explicit Sovereign read-head owner mode.
The recovery branch contains its server, callback client and CLI/TUI integration;
normal sessions retain their existing behavior. Source recovery does not install
or select a runtime. See [recovery provenance](witnessops-recovery.md).

When an in-flight dynamic tool receives its callback-specific failed
`item/completed` cancellation notification, its external owner must stop its
effects, terminate and reap child processes, and finish cleanup. Only then may
it answer the original `item/tool/call` JSON-RPC request:

```json
{
  "id": "the original server request ID",
  "result": {
    "contentItems": [],
    "success": false,
    "cleanupComplete": true
  }
}
```

The response is bound to the original request, turn and call. Scoped callbacks
accept responses only from their original recipient connections. The cleanup
barrier survives removal of the active turn. Its response path does not wait
on the operation queue that interruption is blocking, and cannot deliver a late
result to a replacement turn. Interrupting all Code Mode cells also waits for
pending callbacks whose cells originated in earlier turns.

No elapsed-time limit, failed result, malformed response, missing/false
acknowledgement, or closed transport is evidence of cleanup. These leave
teardown pending. An acknowledgement is the external owner's assertion;
it is not independent proof of effects on an arbitrary external system.
The offline tests separately inspect real process identities, pidfds and reaping.

Normal responses before cancellation retain their existing completion behavior.
Existing client implementations default the new field to false; they do not
automatically gain authority to assert cleanup. The integrated client retains its owner across a transport disconnect and retries
cleanup against the same server generation. In native foreground read-head mode,
the server and client also share a private SQLite journal in
`$CODEX_HOME/sovereign-callbacks/recovery.sqlite` on the same host. The server
commits the obligation before dispatch. The owner claims the call once before
starting work and commits the observed cleanup result before acknowledgement.
Each record binds the thread, turn, call, request, server generation and a digest
of the per-call capability. The database contains no bearer capability.

If the owner exits after committing the receipt, the still-running original
server can deliver that receipt to the original Core waiter once the connection
detaches. A restarted server counts old obligations during startup and fences
its delivery path to its own generation. A cleaned record from a dead server
preserves the observed outcome even though delivery to its original turn was
lost. A prior-generation attempt with no cleanup receipt holds further dispatch
on that thread. An issued logical call cannot be admitted twice. Missing or
inconsistent evidence, unavailable storage and an unconfirmed child exit leave
the attempt unresolved. Recovery never starts a callback or kills a process by
an old PID. Keep the journal with the owner state when restarting.

A fresh fork CLI can list the 100 most recent callback IDs for a thread, then
read the exact original attempt using the same Codex home:

```sh
codex debug sovereign-callback-status --thread THREAD_ID
codex debug sovereign-callback-status --thread THREAD_ID --turn TURN_ID --call CALL_ID
```

The JSON names the original generation, IDs, state and recorded cleanup result.
`issued` means the server registered an obligation. `claimed` means the owner
reserved the one execution slot. Either may outlive a crash with cleanup still
unknown. `cleaned` includes the committed result, while delivery to the original
turn is unconfirmed. `accepted` records acknowledgement by the original server.
A missing identity produces an error. This inspection works with both original
processes stopped, opens an existing journal read-only and performs no delivery.

The callback regressions exercise ordinary and detached-session grandchildren,
delay acknowledgement beyond the graceful interruption timeout, reject wrong
turn/call identities and a foreign connection, and sample process exit/reaping
at the internal abort hook as well as public interrupt and completion messages.
