# Known Limitations and Activation Blockers

## Production activation blockers

1. Payment lifecycle contract alignment.
2. Financial calculation policy alignment.

The proposed financial calculation policy uses exact
decimal arithmetic and HALF_UP rounding.

Source-system business policy approval remains outstanding.

## Runtime portability

The exported modules require 79 explicit runtime bindings.

Some bindings depend on notebook-generated contexts,
snapshots and historical validation evidence.

Independent module namespace execution has been verified.

A completely standalone fresh-process pipeline bootstrap
has not been demonstrated.

Runtime objects are injected by reference. Full isolation
of mutable runtime state is not guaranteed.

## Regression coverage

The exported-module regression passed 1,195 assertions,
including 77 selected data validation evaluations.

These assertions do not represent exhaustive behavioral
coverage of all 334 implementation functions.

## Provenance and source identity

Production-grade stable source-record identity remains
unavailable for some existing source populations.

Canonical outcome metadata is validated, but outcomes
are not cryptographically authenticated against the
original source evaluation.

## Quarantine and recovery

Exported-module quarantine replay uses simulated
committed targets rather than physical Delta writes.

Isolated physical Delta tests were performed earlier
in Step 12.

Real crash recovery and concurrent-writer behavior
have not been comprehensively demonstrated.

## Production status

All registered quality rules remain disabled for
production enforcement.

Permanent Silver, quarantine and monitoring tables
were preserved during exported-module regression.
