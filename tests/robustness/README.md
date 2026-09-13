# OmniStore Robustness Tests

Robustness tests verify data correctness and recovery under failures. They are
modeled after the etcd robustness framework: generate client traffic, inject a
controlled fault, persist an operation history, and validate the recovered
cluster against the acknowledged-write model.

The first implementation intentionally keeps the model small and explicit:

- a successful `WriteAt` must remain readable with the same bytes;
- failed or timed-out writes remain diagnostic history and are treated as
  possible committed values, never as guaranteed values;
- the cluster must return its PGs to `active` after the fault is healed;
- all test data uses the temporary Compose project and its own data volumes.

The design follows the useful parts of the etcd and TiKV robustness suites
without copying their control-plane assumptions:

- etcd-style durable operation history and a replayable expected-state model;
- TiKV-style separation between workload, fault injection, recovery gates, and
  final validation;
- process and network faults are explicit scenario modules, so adding a new
  fault does not change the object model or validator.

This is intentionally a correctness-first smoke suite, not a complete chaos
framework. It currently proves one acknowledged-write invariant under one
fault at a time. Repeated runs and multi-fault schedules can be added after
the single-fault recovery contract is green.

Run the default process-kill scenario with:

```bash
make robustness
```

The fault can be selected without changing the workload:

```bash
OMNISTORE_ROBUSTNESS_FAULT=network-isolate make robustness
OMNISTORE_ROBUSTNESS_FAULT=storage-restart make robustness
```

Results are written under `tests/results/<run-id>/`. The important artifacts
are `history.jsonl`, `workload.log`, `validate.log`, `summary.txt`, and the
cluster diagnostics collected by the common test orchestrator.

The test is successful only when all of these gates pass:

1. the fresh cluster reaches the requested OSD and PG baseline;
2. the workload records at least one acknowledged write before the fault;
3. the fault is injected against the selected service;
4. all expected OSDs re-register and all PGs stay `active` for the settle
   window;
5. every acknowledged object passes `Stat`, exact-size, read, and SHA-256
   validation. If a write timed out during the fault, the validator accepts
   only the acknowledged value or the exact payload of that timed-out request.

This suite currently avoids destructive disk-full and corruption injection.
Those scenarios require isolated quota-controlled fixtures so they cannot
damage Docker Desktop or a developer cluster.

## Current baseline

The framework itself builds and the model tests pass in Docker. The current
OSD process-kill scenario is intentionally red: after OSD1 is restarted, it
repeatedly fails to create the local PG log for `1.6` with SPDK `-28`, and the
PGs eventually become `undersize`. This is recorded as an OmniStore recovery
defect, not hidden by weakening the validator or changing JuiceFS code.
