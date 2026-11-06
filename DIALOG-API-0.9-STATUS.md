# Local API experiment: evidence and limitations

Evaluated on 2026-11-06 in the working tree of
`codex/dialog-api-0.9-experiment`, based on `9fb5ffa`. These results describe
local experimental changes, not a published release. Consumer branches record
an exact stack revision in their experiment notes. The selected architecture is in
[DIALOG-API-0.9-PROPOSAL.md](DIALOG-API-0.9-PROPOSAL.md).

## Run the result

From this checkout:

```sh
cargo run --offline --example dialog_operations
```

The example starts a small peer on loopback UDP and needs no external SIP service.
It establishes a call through the existing `do_invite_async` API, then uses owned
operations for INFO, re-INVITE and BYE. It checks:

- INFO receives a peer 200.
- re-INVITE receives a peer 488, is ACKed, and leaves the call confirmed.
- BYE ends the session; the peer observed the initial and re-INVITE ACKs.

It prints operation identity separately from CSeq, transport acceptance, response
origin and ACK status. Storage, PRACK and session timers are disabled. This is a
bounded signaling demonstration, not a PJSIP/SIPp interoperability run, RTP test,
durable storage adapter or production graceful-shutdown implementation.

## Verified in this working tree

```sh
cargo test --offline --lib --test dialog_api_09 --test dialog_operations
cargo check --offline --all-targets
cargo check --offline --lib --no-default-features --features platform-embassy
cargo fmt --all -- --check
RSIPSTACK_INTEROP_CHECKPOINTS=1 bash scripts/interop/run.sh regression
```

- 744 library tests passed, including four FIFO persistence-barrier tests.
- Two public-API tests passed for detailed restore and legacy/managed ownership.
- Eleven UDP public-operation tests passed.
- All-targets compilation, the Embassy library check and formatting passed.
- 72 documentation tests passed; one ignored.
- 206 PJSIP/SIPp regression scenarios passed with
  `RSIPSTACK_INTEROP_CHECKPOINTS=1`; two known-gap probes and the separate soak
  scenarios were excluded. This is a fresh run of the experimental implementation,
  not the older integration result. Raw artifacts are in the ignored interop output
  directory `target/interop/results/20261106T171844Z-65258/`.
- The runnable example above completed successfully.

The operation tests cover pre-send checkpoint ordering with stack-allocated
CSeq, overlapping requests and dropped waiters, authenticated retries, local versus
peer timeout responses, cancellation before CSeq allocation, a retained 200 after
pre-ACK storage failure, and a late re-INVITE 200 after BYE without resurrection.
They also cover persistent BYE completion, an explicit one-use late-answer cleanup
receipt, offerless failure cleanup with ACK before BYE, and recovery-only BYE that
retains interrupted evidence and rejects an unfinished initial ACK.
The barrier tests cover two writes at the same revision, cutoff ordering, dropped
waiters, storage failure and timeout with unknown outcome.

These tests use public APIs and loopback peers. They do not establish every
concurrency interleaving, a complete constructor audit or full consumer parity.

## Implementation boundary

| Capability | Current evidence / remaining work |
| --- | --- |
| Owned confirmed-dialog requests | Implemented; eleven tests above. |
| First-send ordering | New operations and their authentication/422 retry paths use the queue; the owned 422 path still needs a dedicated result test. Legacy/automatic producers are not all integrated. |
| Response retention | Covered for pre-ACK storage failure and late success. ACK construction/send failures need complete typed-result coverage. |
| Operation correlation | ID and attempts implemented. Application context and explicit attempt/checkpoint correlation are still missing. |
| Stage outcomes | Boolean attempt flags implemented; disabled versus pending/failure stages need richer representation. |
| Persistence cutoff | Implemented and covered independently of revisions. Worker-loss/status behavior and ambiguous adapter errors need further review. |
| Detailed restore | Implemented with unchanged pending evidence and compatibility wrappers. Broader identity/routing validation and optional-runtime capability reporting remain. |
| Restricted recovery | `start_recovery_termination` sends a fresh BYE outside the live registry, preserving original pending evidence in checkpoints. Pending initial ACK is rejected. This is best-effort termination from known routing, not transaction/SDP replay or a general recovery controller. |
| Initial INVITE | Existing machinery retained; owned operation/result contract and advanced early-branch control are incomplete. |
| Incoming responses | Existing response commands/ACK controls retained. A command-queue acknowledgement is not a send receipt; detailed response receipts are missing. |
| Shutdown and overload | Existing protocol lifetimes remain. Managed admission cutoff, complete drain, queue limits and typed overload are not implemented. |
| Compatibility | Raw construction and owned-copy isolation have public tests. Mixed legacy/new methods and all mutation paths still require audit. |

## Three-consumer evaluation

The target is one common API, not three sets of application-specific hooks.
All consumer changes are isolated in local `codex/rsipstack-api09` branches.
Their production worktrees are unchanged. No PR or remote publication was made.

| Consumer style | Current validation | Adapted behavior / remaining boundary |
| --- | --- | --- |
| Durable outbound call service | 142 library tests passed, 1 ignored; all targets compile. | Confirmed INFO/OPTIONS/re-INVITE/BYE use owned operations. Late successful renegotiation cleanup is explicit application policy using its completion receipt. Interrupted snapshots stay outside the live registry and use recovery-only BYE. Initial INVITE/CANCEL and incoming replies retain existing APIs. |
| Programmable signaling agent | 10 library + 7 contract + 34 UDP tests passed; 2 UDP entries ignored; all package targets compile. | Removed prepared requests and application CSeq reservation for managed dialogs. An independent writer commits native snapshots and merges them with business state without stale actor rollback. Native recovery uses the same cleanup API. Initial setup, unselected forks, legacy records without native metadata and incoming responses retain existing paths. |
| Media B2BUA | 143 library tests passed; all targets compile. | Confirmed keepalive OPTIONS and teardown BYE are stack-owned. Dropping probe observation no longer aborts accepted SIP work. Existing initial call, media/SDP negotiation, response and WaitAck APIs remain. |

A graceful restart test now waits for observed SIP quiescence before shutdown;
sending ACK alone does not prove it was processed. Interrupted restart tests keep
the conservative termination policy. Writer tests reopen the database to check
CSeq, retained pending evidence, stale-save merging and absence of resurrection.

These are working consumer adapters to the implemented experimental surface,
not certification of the full target design. Initial owned operations, incoming
response receipts and a general bounded shutdown API remain release work.
PRACK and session timers remain disabled in the outbound service and signaling
agent. Existing compiler warnings in consumers are outside this change.

## Integration and release gates

The experimental branch is a temporary development boundary. The intended result
is additive facilities over the same protocol implementation, reviewed in small
changes, not a permanent second stack or separate SIP engine. The snapshot builder
migration is already a distinct compatibility change; other breaks require a
specific demonstrated need and migration path.

Before production qualification, finish the missing contracts above, then rerun
consumer suites and PJSIP/SIPp tests with persistence both disabled and enabled. Test long resource
lifetimes/packet loss separately. No upstream publication is part of this local
evaluation.

The older 206-scenario interop results in [LOCAL-INTEGRATION.md](LOCAL-INTEGRATION.md)
belong to the correctness integration commit named there, not this experiment.
