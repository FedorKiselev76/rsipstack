# Dialog API contracts proposed for 0.9.0

Status: design proposal, not implemented API. Names below are provisional.
Maintainer agreement is required before changing public interfaces or selecting a
release. The package version is not changed by this document. The existing
snapshot builder migration is documented separately in `MIGRATING-0.9.md`.
This proposal builds on the pending snapshot and persistence changes in
[#245](https://github.com/restsend/rsipstack/pull/245) and
[#244](https://github.com/restsend/rsipstack/pull/244).

The goal is a dialog layer that owns protocol state while applications own
storage, call policy, media, and external side effects. Ordinary clients must
remain usable without persistence, lifecycle subscribers, PRACK, or session
timers. Correctness fixes should be reviewed separately from these API changes.

## 1. Protect live protocol state in the breaking release

Current public `DialogInner` fields allow callers to mutate identity, state,
CSeq counters, contacts, and routing without registry updates or snapshot and
persistence synchronization. Documenting this escape hatch cannot provide a
coherent-state guarantee for those writes.

Proposed change: make live protocol fields crate-private and route changes
through managed operations. Make raw tag mutation internal too. Keep immutable
identity values available for reading. Audit `DialogLayerInner` and constructors
accepting an arbitrary inner object for equivalent bypasses before promising a
closed mutation boundary. Do not remove low-level transactions: they remain a
separate interface for applications that deliberately own their own dialog logic.

| Existing use | Migration direction |
| --- | --- |
| Read live fields individually | Use `id()`, `role()`, `state()`, or one `snapshot()` when a coherent set is needed. |
| Write local/remote CSeq | Submit a managed request; the stack reserves local sequence values and admits incoming requests. |
| Change tags on an established dialog | Create a distinct dialog/branch; do not rename an existing identity. Early tag installation remains an internal registry operation. |
| Set state to confirmed/terminated | Use the appropriate response, cancellation, or termination operation. |
| Override Contact or routing | Configure initial options, handle an accepted target refresh, or restore a validated snapshot. Audit existing public target setters; any retained override must have explicit synchronization and persistence semantics. |
| Reconstruct persisted state | Use `DialogSnapshot::builder` and validated layer restoration. Saved data is distinct from a live mutable dialog. |

This is a real source break for users of `DialogInner`, even if current bundled
examples do not exercise it. Include downstream compile fixtures and migration
examples in the implementation PR. Avoid unnecessary breaks to immutable values
and existing high-level methods. Snapshot fields may remain inspectable; builders
and restore validation serve different purposes from live-state encapsulation.

## 2. Separate command admission, storage, signaling, and session state

A command being accepted into a queue is not evidence that storage committed,
that transport accepted a packet, or that a peer replied. A successful SIP
response also does not prove that the session is still active when an application
observes the result.

Add an optional operation-handle interface alongside existing convenience
methods. A possible shape, for discussion only:

```text
start_request(options) -> Result<DialogOperation, AdmissionError>
DialogOperation::id() -> OperationId
DialogOperation::wait() -> OperationCompletion
OperationCompletion::response() -> Option<&Response>
OperationCompletion::signaling_result() -> Result<&SignalingCompletion, &OperationError>
OperationCompletion::dialog_state() -> &DialogState
```

The handle represents work accepted by the stack, not an editable raw request.
An operation may include several transaction attempts, such as 401/407 or 422
retries. Give attempts distinct identities. Preserve their observed messages in
checkpoints or an opt-in attempt feed; distinguish them from the operation's final
response. Error results must retain an observed response when one exists, even if
subsequent persistence, ACK transmission, or SDP handling failed. Use extensible
types with private construction and accessors, rather than adding required public
fields in every later release.

Define these boundaries explicitly:

| Boundary | Proposed meaning |
| --- | --- |
| Admitted | Preconditions passed and the stack owns the accepted command. This alone does not promise a send. |
| Checkpoint committed | The application storage callback acknowledged the exact checkpoint. No atomic commit-and-network-send is implied. |
| Transport accepted | The transport accepted the send. This is not proof of remote receipt. |
| Response observed | A matching SIP response was received; retain the original message and attempt identity. |
| Signaling completed | Method-specific work, including required ACK handling, completed or failed. This does not mean every retransmission timer expired. |
| Session terminated | The session ended; remaining transaction duties may still run. |

Keep local admission failure, timeout, transport failure, storage failure, and
unknown storage outcome distinguishable. For the new owned-handle API, dropping
an observer should not silently undo already accepted work. Define explicit
cancellation separately from dropping the handle; document the existing methods'
future-drop behavior rather than changing it silently.

A late 2xx remains an observed successful SIP response even if BYE has already
ended the session. It must not reactivate that session. Required ACK and retained
transaction handling continue under their protocol lifetimes. Session termination
and the Accepted transaction lifetime are separate concepts in
[RFC 3261 section 15.1.1](https://www.rfc-editor.org/rfc/rfc3261.html#section-15.1.1)
and [RFC 6026 section 7.2](https://www.rfc-editor.org/rfc/rfc6026.html#section-7.2).
This does not establish a universal requirement for an additional BYE after every
late re-INVITE response; that race needs a separate protocol and policy decision.

Do not require every INFO to wait for ACK merely to satisfy one consumer's
command ordering. Offer an explicit completion wait where the application needs
it. Preserve existing convenience methods and their documented semantics until a
separate migration is justified.

Use the existing persistence hook for application-owned pre-send storage before
adding a generic two-phase request API. If a separate prepare/send interface is
needed, its prepared value must own the CSeq reservation, original route context,
single-use send right, and abandonment policy. An editable `Request` alone loses
those guarantees, especially after strict-route wire encoding.

## 3. Provide a persistence barrier independent of snapshot revision

`last_committed_revision` is diagnostic state, not a queue-drain guarantee.
Several checkpoints may share a dialog revision. Waiting for a revision cannot
prove that a later write at the same revision has committed.

Proposed additive interface:

```text
persistence_barrier() -> Result<PersistenceBarrier, PersistenceError>
PersistenceBarrier::wait() -> Result<(), PersistenceError>
```

Creating the barrier synchronously captures a cutoff in the serial persistence
queue, under the same ordering mechanism as checkpoint admission. It covers only
work accepted before that cutoff. Work admitted afterward does not extend the
wait. Completion is driven by a queue marker or monotonically assigned work ID,
not by comparing snapshot revisions. A work ID is process/incarnation-scoped and
must not be presented as a durable storage-schema or global idempotency key.

Persistence-disabled dialogs return an immediately completed barrier. A poisoned
worker returns failure. A write timeout preserves the distinction between known
failure and unknown commit outcome. Dropping a barrier waiter does not cancel
accepted writes. Storage callbacks run without dialog locks and must not await a
barrier or another operation that depends on their own completion.

For shutdown, the application first stops admitting commands, then waits for the
chosen signaling boundary and persistence cutoff while keeping the executor alive.
It separately chooses whether calls are terminated or saved for later recovery.
A persistence barrier alone does not stop new packets, drain transport, expire
transaction timers, or remove every dialog. Document registry ownership and
removal consistently. Add queue/pending-work diagnostics; bounded queues need a
specified overload result before being introduced.

## 4. Explain restoration outcomes without silently resuming unfinished work

Add a detailed restore method with non-exhaustive outcomes and structured
validation failures. Keep existing boolean restore methods as compatibility
wrappers with the same meanings.

Candidate outcomes are `Restored`, `AlreadyPresent`, `SkippedNonConfirmed`, and
`RecoveryRequired`; invalid metadata is a structured error. Distinguish unsupported
resume capabilities if such cases exist in the implementation. Application storage
decoding and schema-version errors stay in the application's decoder.

An existing dialog must never be replaced by a restored record. Concurrent
restores must still insert at most one instance. Unfinished operations must remain
visible, and unknown/missing recovery metadata must not be treated as proof of
quiescence. The detailed method must not replay interrupted SIP transactions or
lifecycle notifications. A future termination-only recovery mode needs its own
contract and tests; clearing pending markers to force normal restoration is not
that contract.

## 5. Keep early branches as a separate feature

An advanced initial-INVITE controller could own the transaction and expose
several early dialogs, each with its own immutable identity and offer/answer
history. First compare that need with the existing low-level transaction API.
Keep the ordinary one-dialog `accept`/`reject` path short. Do not implement early
branch control by adding a public setter for an established dialog's local tag.
This feature is not a prerequisite for the correctness fixes or persistence
barrier, and should not be bundled into their PRs.

## Implementation and review sequence

1. Merge independently reproduced registry, CSeq, routing, fork ACK, and existing
   checkpoint-contract fixes. Preserve API compatibility where the fix permits it.
2. Agree on the live-state mutation boundary for 0.9.0. Audit external constructors
   and setters, then ship encapsulation with migration examples and compile tests.
3. Add the persistence barrier and detailed restore outcomes independently; both
   can remain opt-in/additive. Do not make users adopt the operation handle first.
4. Agree on operation outcomes, cancellation, and ownership; implement the new
   handle without changing the return meaning of existing convenience methods.
5. Design multi-branch initial dialogs separately once the simpler consumers work.

Required evidence for implementation PRs includes:

- Public-API examples for both original dialog roles, including disabled optional
  features and compatibility wrappers.
- Two distinct writes at the same revision: a barrier must wait for both when
  both precede its cutoff, and must not wait for later writes.
- Storage rejection, timeout with unknown outcome, dropped waiters, and shutdown
  with queued writes, without invoking user code under dialog locks.
- A final response retained across ACK/storage failure; authenticated and 422
  retries with distinct attempts; BYE followed by a late successful re-INVITE
  without session resurrection.
- Concurrent restore, existing-dialog preservation, old persisted records,
  malformed runtime metadata, and pending work that requires recovery.
- Bounded resource lifetimes for operations, dialog registry entries, ACK caches,
  and storage workers, with UDP loss/retransmission tests and long runs separate
  from the short PR checks.

Database selection, billing/CDR rules, provider selection, media transformation,
and application-specific retry/cleanup policy remain outside the stack. This
proposal is motivated by downstream integration failures; it does not claim to
copy another stack's API or to implement complete application recovery.
