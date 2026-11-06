# Local integration of submitted PRs

This document records the correctness integration baseline. In the local
`codex/dialog-api-0.9-experiment` checkout, use
[DIALOG-API-0.9-STATUS.md](DIALOG-API-0.9-STATUS.md) for the subsequent API
experiment; the baseline test counts below do not qualify those later changes.

This branch combines the submitted changes on upstream `main` at `895d443`.
It is an integration checkout, not a replacement for the individual PR branches.

| PR | Change | Integrated head |
| --- | --- | --- |
| #239 | Established-dialog re-INVITE bridge | `b396c8f` |
| #240 | Opt-in PRACK / 100rel | `c6a2872` |
| #241 | Opt-in RFC 4028 session timers | `b73dd95` |
| #242 | Separate session soak tests | `abd91ff` |
| #245 | Consistent snapshots and snapshot builder | `84fa906` |
| #244 | Opt-in persistence checkpoints | `3a77a7f` |

The base already contains the proxy/B2BUA fixtures (#237), per-request re-INVITE
control (#238), and lifecycle notifications (#243).

## Integration adjustments

The merge retains both receipt-time lifecycle observers and session-timer
negotiation, and both persistence barriers and reliable provisional handling.
The interop runner retains the proxy/B2BUA suites and the separate soak mode.

Two additional regressions cover interactions between session timers and
persistence:

- An INVITE retry after 422 retains the dialog's storage barrier and receipt
  timing. A failed write prevents transmission of the retry.
- An automatically answered bodyless UPDATE records a pending negotiation before
  its response and commits the refreshed remote target after completion.

Both changes are included in PR #241 through commit `74d8de1`. The timer PR
now depends on #240 and #244; #244 depends on #245. The snapshot and persistence
PRs remain independent of the optional bridge, PRACK and session-timer features.

## Additional correctness branches

Four independent branches start from the same upstream base. They do not bundle
the pending bridge, PRACK, session-timer, or snapshot features:

| Branch | Change | Head |
| --- | --- | --- |
| `codex/fix-dialog-registry-identity` | Structured registry keys and ambiguity-safe legacy lookup | `6d0584e` |
| `codex/fix-dialog-remote-cseq` | Reject stale requests in both original roles | `730f3f8` |
| `codex/fix-dialog-strict-routing` | Preserve dialog routing context through strict routing and ACK construction | `5f96ced` |
| `codex/fix-fork-ack-cache` | Replay the exact ACK and destination for each known fork | `569ec20` |

The integrated checkout adapts the new public-API fixtures to the pending
snapshot builder and preserves the same routing/ACK guarantees in optional
PRACK and persistence paths. The retired reliable-dialog registry also uses
structured keys. These integration adjustments are kept out of the independent
bugfix branches.

PR #244 additionally preserves negative INVITE finals and accepted re-INVITE
targets before ACK. PR #241 includes that dependency and checks the ordered
422/200 checkpoints during a successful retry, rather than expecting only the
successful response to be saved.

The separate [API design](DIALOG-API-0.9-PROPOSAL.md) describes ownership and additive
operation/barrier/restore contracts. Those interfaces are absent from the
correctness integration baseline; their later experimental implementation has its
own evidence and limitations in the status document linked above.

## Reproduce validation

```sh
cargo test
cargo check --all-targets
cargo check --lib --no-default-features --features platform-embassy
cargo fmt --all -- --check
bash scripts/interop/run.sh regression
RSIPSTACK_INTEROP_CHECKPOINTS=1 bash scripts/interop/run.sh regression
```

The regression suite selects 206 external-peer cases. The two documented
SHA-256 Digest gap probes remain separate and are not treated as passing tests.

### Correctness verification on 2026-11-06

The combined code at `4081ad194134e4999913e62c0ddc9f4ae895a2e5` passed:

- 740 library tests, 24 public-API correctness tests, 7 harness tests,
  7 snapshot reconstruction tests, and 72 doctests (one doctest ignored).
- All-targets and Embassy library checks, plus formatting.
- Seven unchanged downstream dialog-contract tests, against the exact commit.
- All 206 regular PJSIP/SIPp scenarios with persistence disabled, and all 206
  again with `RSIPSTACK_INTEROP_CHECKPOINTS=1`. The flag enables persistence in
  dialog fixtures; standalone proxy/B2BUA programs keep their own setup.

Four original application-level reproductions were also run in an isolated
consumer checkout, with the same stack commit and unchanged test assertions.
The negative-final checkpoint, pre-ACK refreshed Contact, and per-fork ACK tests
pass. The fourth test still fails: it expects a further BYE to a refreshed target
after a late re-INVITE 200 following an already completed BYE. Session resurrection
is prevented, but that extra cleanup policy has not been established as a general
stack requirement. This run is not evidence of a complete application migration.

For each of `update` and `reinvite`, a bounded soak run uses real timers,
two rounds of two concurrent calls, two refreshes per call, and one dropped
refresh response per round:

```sh
RSIPSTACK_INTEROP_CHECKPOINTS=1 RSIPSTACK_SOAK_ROUNDS=2 \
RSIPSTACK_SOAK_CALLS=2 RSIPSTACK_SOAK_REFRESHES=2 \
bash scripts/interop/run-soak.sh update
```

Replace `update` with `reinvite` for the other refresh method. See
[SOAK.md](tests/interop/SOAK.md) for the cleanup assertions and the limits of
process RSS measurements.

## Scope

The features remain opt-in. The snapshot API migration described in
[MIGRATING-0.9.md](MIGRATING-0.9.md) still requires upstream release coordination.
Restoring a dialog does not restore session timers or replay interrupted SIP
transactions. The bridge does not implement reliable provisional offer/answer
bridging or a shared session timer across call legs.
