# Local integration of submitted PRs

This branch combines the submitted changes on upstream `main` at `895d443`.
It is an integration checkout, not a replacement for the individual PR branches.

| PR | Change | Integrated head |
| --- | --- | --- |
| #239 | Established-dialog re-INVITE bridge | `b396c8f` |
| #240 | Opt-in PRACK / 100rel | `c6a2872` |
| #241 | Opt-in RFC 4028 session timers | `74d8de1` |
| #242 | Separate session soak tests | `abd91ff` |
| #245 | Consistent snapshots and snapshot builder | `84fa906` |
| #244 | Opt-in persistence checkpoints | `1d2d083` |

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
