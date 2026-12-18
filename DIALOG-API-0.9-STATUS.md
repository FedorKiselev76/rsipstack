# Local API experiment: evidence and limitations

Evaluated on 2026-11-06 in the working tree of
`codex/dialog-api-0.9-experiment` (now `smart-api`), based on `9fb5ffa`.
These results describe
local experimental changes, not a published release. Consumer branches record
an exact stack revision in their experiment notes. The selected architecture is in
[DIALOG-API-0.9-PROPOSAL.md](DIALOG-API-0.9-PROPOSAL.md).

## Managed interface additions

The local `codex/dialog-api-isolation` branch now separates phase-only
`DialogState` from the ordered `DialogEvent` stream. Incoming requests carry a
managed responder, while notifications never carry response capabilities.
`Body` and `InviteOptions` build typed bodies without copying an existing Vec.
Managed admission closure, bounded signaling drain and read-only diagnostics
share a private tracker; explicit cleanup and incoming protocol handling remain
available during drain. This is not endpoint/transaction retirement.

`start_refer` and `start_notify_refer` use the owned executor.
Opt-in `start_reinvite_with_retry` retains every attempt and applies RFC 3261
491 backoff. Cancellation and dialog termination stop later attempts; dropping
observers does not. Existing `start_reinvite` remains a single attempt.
Proxy operations are also available under `proxy::v2managed`; their root paths
remain compatible aliases to the same owned implementation.

See [MANAGED-DIALOG-API.md](MANAGED-DIALOG-API.md) for compiled examples,
capability differences and the exact drain contract. Standalone managed subscriptions
now include initial NOTIFY races, forked tags, refresh/unsubscribe, notifier expiry,
CSeq/routing checks and Timer N. Legacy subscription/publication modules are unchanged. Managed
publication now covers create, refresh, modify, remove, ETag rotation, authentication
and server response ownership, with four UDP regressions and two SIPp scenarios
(UDP/TCP). Publication-store persistence remains application-owned.

## Run the result

From this checkout:

```sh
cargo run --offline --example dialog_operations
```

The example starts a small peer on loopback UDP and needs no external SIP service.
It establishes a call through `start_invite`, then uses owned operations for INFO and
re-INVITE, followed by `start_termination`. It checks:

- INFO receives a peer 200.
- re-INVITE receives a peer 488, is ACKed, and leaves the call confirmed.
- BYE ends the session; the peer observed the initial and re-INVITE ACKs.

It prints operation identity separately from CSeq, transport acceptance, response
origin and ACK status. Storage, PRACK and session timers are disabled. This is a
bounded signaling demonstration, not a PJSIP/SIPp interoperability run, RTP test,
durable storage adapter or production graceful-shutdown implementation.

## API generation boundary

The `codex/dialog-api-isolation` work separates the compatibility interface from
`dialog::v2managed`, retaining the familiar module structure on the new side:
`v2managed::invite_dialog::InviteDialog` and
`v2managed::dialog_layer::DialogLayer`. Existing public imports remain valid.
Both APIs are included in ordinary builds, with or without default Cargo features.

- `core/` holds shared protocol handling and registry/state machinery. Original
  module paths load these files for compatibility; the SIP implementation is not
  duplicated.
- `operations/` owns request, initial INVITE, incoming, response and termination
  drivers. Internal session timers and re-INVITE bridges use this executor and
  response receipts, not deprecated signaling methods.
- `legacy/` contains borrowed signaling methods, compatibility conversions and
  initial-INVITE cancellation-on-drop policy. `client_dialog.rs` and
  `server_dialog.rs` are retained unchanged from the experiment's base.
- `v2managed/` exposes separate, encapsulated handles. Event responders and states
  nested in completion results cannot expose legacy operations. Both layers use
  the same protocol engine but have distinct registries and live handles.

The legacy adapter retains the guard against invoking the original operation
experiment on externally mutable `DialogInner` values. Managed handles are only
created/restored by their own layer; their executor does not select an old/new
mode. Raw legacy state still has its historical missing-ACK teardown policy in
the shared protocol code. This remaining compatibility rule is not a second
transaction engine and is covered by the legacy missing-ACK regressions.

The exact pre-experiment upstream versions of the old files could not simply
replace the shared implementation: doing so would remove already implemented
protocol, persistence and extension fixes. Compatibility wrappers were retained
and their protocol dependencies remain shared instead.

The boundary audit script excludes the legacy adapter using an internal cfg and
runs the managed request and incoming-dialog tests. Default library regressions
continue to exercise old-only behavior. Consumer migration branches are separate
from ordinary working directories; their notes pin the tested stack commit.

Validation of the separation block: 744 library tests, 84 external public-API
tests, 86 documentation tests (one ignored), and all 206 PJSIP/SIPp regression
scenarios passed. Interoperability was run with persistence checkpoints enabled.
All-targets, Embassy and ordinary no-default-features library builds passed.
The internal no-legacy audit passed 12 public tests. The migrated B2BUA passed
143 library tests; CallAPI passed 143 (one ignored), and the router passed 54
(two opt-in load tests ignored). These are local checks, not production validation.

## Verified in this working tree

### Incoming ownership and migration guards

The latest block replaces application-owned initial UAS drivers with
`start_incoming_invite` and adds synchronous `start_incoming_request` admission.
It includes explicit early UAS branches, initial transport-send observation,
distinct Request-URI and To, and optional raw provisional-response observation.
The raw observer does not mean extension negotiation or SDP has been accepted.
Owned UAC exchanges retain late-success ACK and cleanup after a negative final.

Validated BYE metadata is checkpointed before terminal accounting notification.
The stack owns initial ACK ordering for subsequent outgoing commands and
preserves a received ACK's dispatch before the next incoming re-INVITE.

Legacy signaling methods remain public with `#[deprecated]` migration hints.
The three application adapters reject deprecated calls at compile time. Old-only
behavior and new owned operations have separate regression coverage; mixed-mode
ownership guarantees are not promised. Earlier sections below record intermediate
milestones, including limitations subsequently closed by this block.

The signaling router's B2BUA mode now uses managed initial INVITE/CANCEL, early
branches, incoming responses and termination. It no longer adopts a confirmed
dialog after doing initial signaling itself. Legacy storage reconstruction remains
explicit and conservative; unfinished initial ACK replay is still unsupported.
A general admission cutoff/drain API and long-duration qualification remain open.

Validation for this block: 744 library tests (including legacy behavior), 49
public API tests and 79 documentation tests passed; one documentation test is
ignored. The early-BYE reproducer below is now a passing regression.
All-targets and Embassy checks passed. The 206-scenario PJSIP/SIPp
regression suite passed with persistence disabled and enabled. Consumer package
results: 143 media B2BUA tests; 54 signaling-router tests with two intentionally
ignored entries; CallAPI 143 library tests with one database-dependent test
ignored. Consumer notes record additional integration checks and the exact stack
revision. These results do not certify mixed legacy/owned calls on one dialog.

### RustPBX source compatibility assessment

Read-only assessment of `restsend/rustpbx` main at
[`10c792f84a2f18b5d86063c350b2524f5a6e5a4e`](https://github.com/restsend/rustpbx/tree/10c792f84a2f18b5d86063c350b2524f5a6e5a4e),
whose manifest selects rsipstack 0.8.1. RustPBX has not been migrated or built
against this experiment. This assessment establishes integration work, not
downstream compatibility certification.

| Existing consumer behavior | Managed API mapping / migration requirement |
| --- | --- |
| Independent caller/callee dialogs, media transforms, hold/resume | Keep those application policies; use `start_reinvite` and inspect the retained response and signaling outcome separately. `ReinviteBridge` is optional. |
| Incoming INFO, OPTIONS, re-INVITE and NOTIFY events | Keep state-channel dispatch and application handlers; use response receipts. Admit transactions synchronously before asynchronous handling. |
| REFER, transfer, recording control and SIP-fragment NOTIFY | Use generic managed requests with application headers/body; transfer and media policy stay outside the stack. |
| Attempt deadlines and losing outbound forks | Retain operation/dialog handles and explicitly request cancellation/termination. Dropping a managed observer does not cancel an INVITE. |
| Borrowed `&mut Transaction` middleware | Run authentication/routing first, then transfer the transaction to the owned driver. Preserve early 100 Trying while routing is pending. |
| Per-leg session refresh and 422 retry | Initially keep RustPBX's timer controller and leave stack timers disabled. Enabling both controllers would create competing refreshes. |

The cancellation difference is explicit in RustPBX's
[attempt loop](https://github.com/restsend/rustpbx/blob/10c792f84a2f18b5d86063c350b2524f5a6e5a4e/src/proxy/proxy_call/sip_session/session.rs#L7596).
Its [borrowed incoming dispatch](https://github.com/restsend/rustpbx/blob/10c792f84a2f18b5d86063c350b2524f5a6e5a4e/src/proxy/call.rs#L2532)
and [refresh controller](https://github.com/restsend/rustpbx/blob/10c792f84a2f18b5d86063c350b2524f5a6e5a4e/src/proxy/proxy_call/sip_session/session.rs#L9464)
make these semantic changes necessary; method renaming alone is insufficient.

One concrete gap was reproduced and fixed from the
[early-BYE cleanup path](https://github.com/restsend/rustpbx/blob/10c792f84a2f18b5d86063c350b2524f5a6e5a4e/src/proxy/proxy_call/sip_session/session.rs#L1859):
the owned incoming driver answered an early BYE but left the original INVITE
without its final response. [RFC 3261 section 15.1.2](https://www.rfc-editor.org/rfc/rfc3261.html#section-15.1.2)
requires answering pending requests and recommends 487. The initial probe
failed with a bounded timeout. It is now enabled, together with
three additional regressions:

```sh
cargo test --test dialog_setup_operations owned_early_bye
```

The driver queues 487 through shared final-response admission and retains its
retransmission/ACK lifetime after the early dialog ends. A previously admitted
200, including one waiting for storage, is not replaced. BYE for an older logical
branch terminates that branch without rejecting the active response branch.
The tests cover both branch identities and a lost first 487. This resolves the
reproduced gap; a complete RustPBX migration and its own suites remain necessary
before claiming downstream compatibility. No RustPBX production behavior was
changed by this assessment.


### Local responses outside dialogs

`Transaction::start_final_response(status, headers, body)` consumes an incoming
server transaction and returns the existing `ResponseReceipt`. It covers local
final responses such as standalone OPTIONS and 400/481 rejection, without
allocating a dialog or introducing a second receipt model. The stack constructs
identity and length headers, owns sending, retransmission and ACK retention, and
continues after an observer is dropped. Forced endpoint shutdown remains an
explicit interruption.

The method accepts final responses only. ACK cannot be answered, and successful
INVITE responses use the dialog API. Ownership prevents repeated use of the same
transaction object; already completed raw transactions are rejected. Existing raw
APIs remain available. Headers cannot override identity, routing or Content-Length,
including compact names. Invalid admission consumes the transaction without an
automatic fallback response. Non-dialog responses have no dialog checkpoint.

The media B2BUA's dispatcher now uses this API for standalone OPTIONS and local
errors. This extends its managed response path beyond dialogs. The six public
regressions cover UDP response caching, negative INVITE retransmission, matching
and missing ACK, dropped observers during a blocked send, transport failure,
forced shutdown and invalid admission. They also exposed and corrected negative
INVITE ACK-timeout receipts being reported as owner loss.

Validation passed: all 6 new public response tests, 744 library tests, 15 initial
call/termination tests, and 77 documentation tests (one ignored). All-targets,
Embassy and formatting checks passed. The media B2BUA passed all 143 library
tests, all-targets compilation and its debug binary build. The 206-scenario
interop result below belongs to the preceding termination block; it was not
rerun for this response-only addition.

### Unified session termination and the media B2BUA

`InviteDialog::start_termination(TerminationOptions)` now owns termination in
all call phases. Applications choose a reason and the rejection status for an
unanswered incoming call. The stack selects cancellation, rejection or BYE,
waits for the UAS ACK boundary, and preserves separate signaling results.
Repeated termination calls share one operation; dropping a waiter does not
cancel it. A session ends when BYE is handed to its transaction, while the
operation continues observing its response and required checkpoints.

The media B2BUA now uses this API for both legs, including early cancellation,
a final response already admitted, WaitAck, ACK timeout and late successful
responses. Incoming responses use receipts; keepalive uses owned OPTIONS.
The router delegates dialog matching and remote CSeq validation to rsipstack,
including OPTIONS in early dialogs and WaitAck. The incoming dialog driver owns
100 Trying. Standalone OPTIONS and rejection of requests without a matching
dialog remain transaction-level dispatch work.

Media and SDP remain application policy: this consumer answers re-INVITE/UPDATE
independently on each media leg. It does not use the library's `ReinviteBridge`.
The earlier mention of an existing re-INVITE bridge in this document referred
imprecisely to that application media policy.

Validation passed: 744 library tests, 2 ownership/restore tests, 11 confirmed
operation tests, 15 setup/termination tests and 10 proxy operation tests. The
termination regressions cover queued success, wrong/matching/missing ACK,
coalesced observers, early rejection, owner loss, early cancellation, late success,
termination before first poll, and delayed/failed persistence. Documentation tests
passed (75 passed, one ignored); all-targets, Embassy, formatting and the runnable
example passed. The 206 PJSIP/SIPp regression scenarios passed with persistence
enabled; artifacts are in `target/interop/results/20261106T194447Z-56423/`.
Known-gap probes and soak scenarios are outside this selection.

The media B2BUA passed 143 library tests, all-targets compilation and its debug
binary build using the prepared native codec cache. This closes its remaining
dialog call-site fallbacks; it does not implement a general shutdown/drain API or
complete the signaling-agent migration.

### Separate proxy API

`rsipstack::proxy` now owns single-target stateful forwarding without allocating
dialogs. [PROXY-API-EXPERIMENT.md](PROXY-API-EXPERIMENT.md) describes routing,
operation observation, cancellation, endpoint shutdown and scope. Its example is
included in module documentation and compiled by the documentation tests.

The existing transaction engine gained an explicit forwarding mode. It relays
forked/repeated 2xx and reliable provisional responses, dispatches end-to-end ACK,
keeps CANCEL/non-2xx ACK hop-by-hop, and handles proxy Timer C. UA transactions
retain their existing behavior. This block adds no further public transaction
event variants beyond the earlier response-receipt change.

After the final Timer C changes, 744 library tests, 2 ownership/restore tests,
11 confirmed-operation tests, 9 setup-operation tests and 10 proxy-operation
tests passed. The eleven PJSIP/SIPp proxy scenarios passed over UDP/TCP; artifacts
are in `target/interop/results/20261106T191635Z-37197/`. The broader 206-scenario
regression suite passed with persistence enabled before that final proxy-specific
Timer C refinement (`target/interop/results/20261106T191111Z-32197/`).
All targets, the Embassy library check and formatting passed. Documentation
tests passed (74 passed, one ignored), including the public proxy example.

The signaling agent now has a separate opt-in proxy startup mode and Starlark
`proxy_route` contract. Three additional native proxy tests passed alongside the
existing 10 library, 7 contract and 34 UDP tests (2 UDP entries remain ignored).
Nine embedding/policy tests and compilation of all host targets with the
`sip-agent` feature passed. Matching policies live in a separate local configuration
branch; existing policies continue to select B2BUA mode. The native agent listener
is UDP, while the stack's external proxy suite also covers TCP. This does not
complete the agent's initial-call/fork migration in B2BUA mode.

### Initial-call operations and response receipts

The working tree now adds `DialogLayer::start_invite`,
`InitialInviteOperation::cancel`, and `start_response` on `InviteDialog` and
`TransactionHandle`. These additions remain experimental. CallAPI and the media B2BUA now use owned
initial INVITEs, explicit cancellation and response receipts. The signaling agent
uses incoming in-dialog response receipts but retains its separate initial/fork
path; full initial-call migration is not complete.

The latest library/public-API run passed 744 library tests, two ownership/restore
tests, eleven confirmed-operation tests and nine new UDP setup-operation tests.
The new tests cover dropped waiters, cancellation before first poll, deferred
CANCEL with separate INVITE/CANCEL responses, a late 200 followed by ACK/BYE,
response persistence barriers/failure, matching ACK and missing ACK, owner loss,
duplicate final admission, a final response queued until PRACK, and cancellation
after an authentication retry waiting for that attempt's own provisional response.

All-targets compilation, the Embassy library check, formatting and the runnable
example also passed. Documentation tests passed (73 passed, one ignored).
A fresh PJSIP/SIPp regression run passed all 206 scenarios with
`RSIPSTACK_INTEROP_CHECKPOINTS=1` after these initial-call changes. Raw artifacts
are in `target/interop/results/20261106T184117Z-94574/`. Known-gap probes and soak
scenarios are outside this regression selection.

Response receipts require the owning incoming-transaction handler to keep
running. They report owner loss; they do not introduce a new incoming dispatcher
or complete shutdown/drain policy. Broader 422, fork, transport-failure and incoming re-INVITE receipt coverage and
complete signaling-agent migration remain.
The new public `RespondTracked` variants require updating exhaustive matches on
`TransactionEvent` and `TransactionCommand` in low-level consumers.

The following original baseline results belong to `43421d5`; the fresh run above
provides interoperability evidence for the later initial-call changes.

### Confirmed-operation baseline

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
| Initial INVITE | Owned initial operation and explicit cancellation added in the working tree, with setup tests above. Advanced early-branch control and complete consumer coverage remain. |
| Incoming responses | Send/ACK receipts added to existing command machinery, including PRACK queuing. Incoming driver ownership and full re-INVITE/transport-failure coverage remain. |
| Shutdown and overload | Managed admission cutoff and bounded signaling/persistence drain are implemented. Endpoint retirement, queue limits and a general overload policy remain outside this mechanism. |
| Compatibility | Raw construction and owned-copy isolation have public tests. Mixed legacy/new methods and all mutation paths still require audit. |

## Three-consumer evaluation

The target is one common API, not three sets of application-specific hooks.
All consumer changes are in local `codex/rsipstack-api09` branches. Tests use
isolated worktrees. A normal checkout may be switched to this branch explicitly
for local builds; no production service was deployed or configuration published.
No PR or remote publication was made.

| Consumer style | Current validation | Adapted behavior / remaining boundary |
| --- | --- | --- |
| Durable outbound call service | 142 library tests passed, 1 ignored; all targets compile. | Confirmed INFO/OPTIONS/re-INVITE/BYE use owned operations. Late successful renegotiation cleanup is explicit application policy using its completion receipt. Interrupted snapshots stay outside the live registry and use recovery-only BYE. Initial INVITE/CANCEL use owned operations; abandoning call setup explicitly requests cancellation as application policy. Incoming replies await send receipts. |
| Programmable signaling agent | 10 library + 7 contract + 34 UDP + 3 proxy tests passed; 2 UDP entries ignored; 9 embedding tests passed; all host targets with the feature compile. | Removed prepared requests and application CSeq reservation for managed dialogs. An independent writer commits native snapshots and merges them with business state without stale actor rollback. Native recovery uses the same cleanup API. Incoming in-dialog replies await send receipts. Initial setup, unselected forks and legacy records without native metadata retain existing paths. Separate proxy mode delegates forwarding to the new proxy layer. |
| Media B2BUA | 143 library tests passed; all targets compile; debug binaries built offline. | Initial INVITE, keepalive OPTIONS, all-phase termination and incoming responses use owned operations/receipts. Dialog matching and remote CSeq validation belong to the stack. Dropped observers do not abort accepted signaling. Media/SDP policy and independent re-INVITE/UPDATE answers remain application responsibilities. |

A graceful restart test now waits for observed SIP quiescence before shutdown;
sending ACK alone does not prove it was processed. Interrupted restart tests keep
the conservative termination policy. Writer tests reopen the database to check
CSeq, retained pending evidence, stale-save merging and absence of resurrection.

These are working consumer adapters to the implemented experimental surface,
not certification of the full target design. Adopting and qualifying the new
initial operations and incoming response receipts, plus endpoint retirement and production qualification, remain release work.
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
