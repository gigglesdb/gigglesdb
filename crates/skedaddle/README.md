<p align="center"><img src="../../brand/skedaddle-boulder.svg" alt="Skedaddle Boulder logo" width="360"></p>

# Skedaddle

Skedaddle lets you check a migration plan offline, copy selected tables, and keep
a supported destination catching up with source changes. It is part of
[GigglesDB](../../README.md).

**Status:** The CLI uses a local-filesystem buffer. Live readiness checks are
incomplete, so it cannot confirm a migration is ready for cutover
(`--until verified-ready` is blocked).

## Quick start

Build prerequisites are Rust/Cargo and native C/C++ build tools. Skedaddle uses
`giggles-core` with RocksDB enabled by default, including bindgen, so Clang/libclang
must be available; the [container build](Dockerfile) also provisions CMake.
Repository contributors should first apply the [local build settings](harness/README.md).

Start with the public offline check. From the repository root, create a sibling
`../skedaddle-work` directory and copy the
complete [example definition](#definition-reference) into
`../skedaddle-work/migration.json`. Then run:

```sh
cargo run --manifest-path crates/skedaddle/Cargo.toml --bin skedaddle -- check ../skedaddle-work/migration.json
```

This builds the CLI and prints a schema-version-1 JSON capability report. For
the unchanged example, **exit 2 (`blocked`) is expected**: `data` contains the
definition digest and capability items, including unverified
`postgresql.preflight` and `selected_objects[0]`. Each item includes evidence and
remediation. Invalid JSON/definitions exit 3. Exit 0 means no critical offline
blockers; it never establishes live readiness.

The output includes these envelope fields (excerpt):

```text
"schema_version": 1,
"command": "check",
"outcome": "blocked",
"exit_code": 2,
"problem": {
  "what": "Offline capability assessment has blocking items"
}
```

The check needs no database, Docker, credentials or `--state-root`. It does not
resolve the example's secret references, run hooks, or create a migration. The
`<work-dir>` buffer placeholder can remain for this offline check. Before any
live operation, choose a dedicated absolute buffer path, supply real endpoint
references and review the restrictions below. `init` commits a definition and
needs an explicit absolute `--state-root`; `start` can perform database effects.

Contributor build/cache settings and Docker qualification commands are in the
[harness guide](harness/README.md).

## Migration directions

| Source → destination | CLI availability | Implementation / evidence |
|---|---|---|
| PostgreSQL 16/17/18 → PostgreSQL 16/17/18 | Copy/catch-up via `pgoutput`. | [Runner](src/runner/operational.rs), [tests](tests/runner.rs), [TLS matrix](harness/pg-matrix.md). |
| MySQL 8.0/8.4 → PostgreSQL | Forward copy/catch-up, GTID ON. | [Runner](src/runner/mysql_forward.rs), [CLI/resume test](tests/mysql_runner.rs), [binlog captures](tests/fixtures/mysql/README.md). |
| PostgreSQL → GigglesDB server | Forward copy/apply; explicit acceptance required. | [Preparation](src/runner/mod.rs), [apply adapter](src/gigglesdb/apply.rs), [real-server tests](tests/gigglesdb_apply.rs). |
| Spanner → PostgreSQL | Components only. | [Snapshot/capture](src/spanner/mod.rs), [emulator captures](tests/fixtures/spanner/README.md). |
| PostgreSQL → Spanner | Components only. | [Destination apply](src/spanner_dest/mod.rs), [apply tests](tests/spanner_apply.rs), [preflight tests](tests/spanner_dest_preflight.rs). |
| GigglesDB → PostgreSQL; other pairs | Not assembled. | [Direction checks](src/runner/mod.rs), [source dispatch](src/runner/operational.rs). |

All CLI runner paths require local-fs. Definitions also accept S3-compatible and
GCS buffers, but the runner's cloud credential adapter is not qualified.
Spanner components are not assembled by `start`/`resume`. GigglesDB embedded and
distributed destinations are blocked; a server destination requires
`destination.gigglesdb.accept_forward_only=true` and has no rollback.

MySQL live `assess` requires explicit planning estimates and a decoder bound.
GTID OFF file-position binding is not qualified for the runner; operational
MySQL cutover and rollback remain blocked.

The linked tests describe coverage and can skip when services are absent. MySQL
captures qualify decoder inputs; Spanner captures come from an emulator.
[Retained research](RETAINED_SPIKES.md) records historical campaigns. This evidence
does not establish full production migration, cutover, rollback or provider qualification.

## Definition reference

Definitions are strict version-1 JSON. Unknown fields are rejected at every level.
Structural errors fail parsing; semantic validation collects errors. Durations
use seconds and storage capacities use bytes. Every `json` fence in this file is
consumed as a full definition by definition/local-sizing tests. Use the complete
example for the offline quick start above.

```json
{
  "definition_version": 1,
  "source": {
    "connection_ref": "env:SKEDADDLE_SOURCE",
    "tls_ca_ref": "env:SKEDADDLE_SOURCE_CA_PATH",
    "engine": "postgresql",
    "version": "17.2"
  },
  "destination": {
    "connection_ref": "file:/run/secrets/skedaddle-destination",
    "tls_ca_ref": "file:/run/secrets/skedaddle-destination-ca-path",
    "engine": "postgresql",
    "version": "18.0"
  },
  "selected_objects": [
    { "schema": "public", "name": "accounts", "kind": "table" }
  ],
  "excluded_objects": [
    {
      "object": { "schema": "public", "name": "scratch", "kind": "table" },
      "reason": "Disposable staging data is rebuilt by the application."
    }
  ],
  "mapping_version": "1",
  "connector_versions": { "source": "0.1.0", "destination": "0.1.0" },
  "buffer": {
    "backend": {
      "type": "local-fs",
      "options": { "path": "<work-dir>" }
    },
    "manifest_put": "create-only"
  },
  "budgets": {
    "max_snapshot_bytes": 1073741824,
    "max_buffer_bytes": 536870912,
    "max_downtime_seconds": 30,
    "max_replication_lag_seconds": 5,
    "max_parallel_tables": 4
  },
  "readiness_policy": {
    "max_lag_seconds": 1,
    "required_consecutive_checks": 3,
    "require_full_validation": true
  },
  "buffer_retention": {
    "min_seconds": 86400,
    "max_seconds": 604800,
    "retain_on_failure": true
  },
  "fence_plan": {
    "application_roles": ["app_writer"],
    "acknowledged_residual_risks": [
      "Privileged operators can bypass the application role fence."
    ]
  },
  "hooks": [
    {
      "name": "prepare-application-fence",
      "phase": "before-fence",
      "timeout_seconds": 30,
      "command": ["application-admin", "prepare-fence"],
      "secret_env": { "ADMIN_TOKEN": "env:SKEDADDLE_ADMIN_TOKEN" }
    }
  ],
  "rollback_contract": {
    "strategy": "restart-from-source",
    "source_retention_seconds": 604800,
    "procedure": "Keep source fenced and retained; operator decides whether to restore source writes before destination writes are accepted.",
    "acknowledged_data_loss_window_seconds": 0
  }
}
```

### Top-level fields and objects

| Field | Meaning |
|---|---|
| `definition_version` | Must be `1`. |
| `source`, `destination` | Connection definitions below. |
| `selected_objects` | Objects explicitly selected for migration. |
| `excluded_objects` | Advisory exclusions, each with `object` and mandatory nonblank `reason`. |
| `mapping_version` | Nonempty requested mapping version. |
| `connector_versions` | Requested `source` and `destination` pins; not proof of installed connectors. |
| `buffer` | Backend and create-only manifest policy. |
| `budgets` | Capacity, lag, interruption and parallelism limits. |
| `readiness_policy` | Lag, consecutive checks and validation requirements. |
| `buffer_retention` | Minimum/maximum retention and failure policy. |
| `fence_plan` | Application roles and acknowledged residual risks. |
| `hooks` | Named commands and their declared secret environment. |
| `rollback_contract` | Strategy, source retention, procedure and acknowledged loss window. |

Object references have `schema`, `name` and `kind`; the example selects a `table`.
An exclusion reason records intent, not proof an object was inspected. Do not
select and exclude the same object. Other object kinds are `sequence`, `view`,
`materialized-view`, `function`, `type` and `extension`; accepting a selector does
not establish connector support for migrating it.

### Connections and references

The PostgreSQL example uses `engine`, `version`, `connection_ref`, `tls` and
`tls_ca_ref` on both endpoints. Engine-specific `mysql`, `spanner` and `gigglesdb`
blocks have separate requirements in the [definition types](src/definition.rs).
PostgreSQL 16/17/18 are the declared version range; a declared version is not a
live observation. See the migration-direction table for runner availability.

`tls` defaults to `"require"`, which requires `tls_ca_ref`.
`"disable-for-local-test"` is the explicit local-only exception and rejects a
simultaneous CA reference. Plain `"disable"` is not accepted. Do not use the
local-test exception as a production policy.

`connection_ref`, `tls_ca_ref`, backend `credentials_ref`, and hook `secret_env`
values accept `env:NAME` or `file:/absolute/path`; Windows drive and UNC forms
are accepted. Inline credentials are not definition values. Parsing is offline;
references are resolved by runtime consumers. The resolved CA value is a UTF-8
PEM-bundle **path**, not PEM contents. There is no implicit DSN, ambient-root or
system-root trust inference. Real trust remains unverified until connection.

The digest is lowercase SHA-256 of compact typed JSON with recursively sorted
keys and preserved array order. It binds references, including CA references,
not secret contents. Whitespace/input key order do not change it. This is the
version-1 contract, not general JSON canonicalization.

### Buffer fields

`buffer.manifest_put` must be `"create-only"`; overwrite is not a policy option.
`buffer.backend` has `type` and matching `options`; unrelated options are rejected.

| Backend `type` | `options` fields |
|---|---|
| `local-fs` | `path` |
| `s3-compatible` | `endpoint`, `bucket`, `prefix`, `region`, `credentials_ref` |
| `gcs` | `bucket`, `prefix`, `credentials_ref` |

Prefixes may be empty. Public S3 endpoints cannot contain userinfo, query
parameters or fragments. Definitions alone do not qualify remote runner assembly.

### Budgets, readiness, retention and fencing

| Field | Meaning |
|---|---|
| `budgets.max_snapshot_bytes` | Positive snapshot capacity. |
| `budgets.max_buffer_bytes` | Positive buffer capacity. |
| `budgets.max_downtime_seconds` | Interruption budget; zero is representable, not guaranteed. |
| `budgets.max_replication_lag_seconds` | Lag budget; zero is representable. |
| `budgets.max_parallel_tables` | Positive table parallelism. |
| `readiness_policy.max_lag_seconds` | Must fit the replication-lag budget. |
| `readiness_policy.required_consecutive_checks` | Positive check count. |
| `readiness_policy.require_full_validation` | Require full validation for readiness. |
| `buffer_retention.min_seconds` | Positive retention minimum. |
| `buffer_retention.max_seconds` | Retention upper bound, consistent with the minimum. |
| `buffer_retention.retain_on_failure` | Requested failure-retention policy. |
| `fence_plan.application_roles` | Nonempty application principals to fence. |
| `fence_plan.acknowledged_residual_risks` | Exact source inventory IDs. Acknowledgments, not mitigation by themselves. |
| `fence_plan.acknowledged_destination_residual_risks` | Optional array of exact destination inventory ID strings, independently reviewed for rollback; defaults to empty. |

### Hooks and rollback

Rollback inventories the live destination before creating its native fence.
Review its exact inventory IDs (including migration principals) in
`fence_plan.acknowledged_destination_residual_risks`; source acknowledgments do
not authorize destination risks. Unknown/stale IDs are rejected with refresh
instructions; unacknowledged risks block rollback. Omission preserves fail-closed
behavior and the existing definition digest. Acknowledgments accept residual
risk, not mitigation; the native destination fence journals and reports each
principal's acknowledgment like the source fence. Recovery replays that durable
configuration instead of reclassifying grants already revoked by the fence.
When a nonempty destination list is supplied, connected `skedaddle check`/
preparation also validates it. Rollback always checks the live inventory again;
review again if destination roles, grants or objects change.

The rollback journal contract (`coordinator::rollback`) records admission and
`rolling-back` atomically, then requires a current-epoch intent before each step
checkpoint. It retains the request identity, absolute deadline and final marker
behind coordinator metadata. Its conservative point of no return is publication
of the reverse-apply intent, before any reverse transaction may commit. A deadline
abort before that point keeps `rolling-back` until destination restoration is
checkpointed; only then does it return to `rollback-window`. Eligibility loss
blocks new transfer and restoration intents, retaining the fences for recovery.
The post-activation owner admits eligible requests and drives the shared rollback
steps under exclusive migration authority. It retains live reverse capture on a
dedicated thread, publishing the exact durable stop receipt before reverse apply.
Native destination fence receipts and the original source snapshot reconstruct
adapters on retry; restart/takeover resumes the journaled step without extending
the deadline. Before reverse-apply intent, a deadline restores the destination
and restarts capture before returning to `rollback-window`. After that intent,
rollback completes or retains fences for operator action. Infrastructure faults
retry; an operator-action result is durably latched for the admitted request.

Each hook has `name`, `phase`, positive `timeout_seconds`, `command` and
`secret_env`. `command` is an executable/argument array. `secret_env` keys name
the supplied environment variables; its values are references. Do not embed
credentials in arguments. Operator phases are `pre-fence`, `post-activate`,
`pre-rollback` and `post-rollback`. The example's `before-fence` is an alias for
`pre-fence`; `after-cutover` aliases `post-activate`. `before-snapshot` parses
but has no operator hook execution adapter. `on-rollback` is rejected as ambiguous.

`rollback_contract` has `strategy`, positive `source_retention_seconds`, nonblank
`procedure`, and `acknowledged_data_loss_window_seconds`. Strategies are
`restart-from-source` and `external-procedure`. A declared procedure is not
evidence of qualified reverse replication.

## CLI and JSON outcomes

The CLI exposes the command tree and wires the local-fs foreground
runner. Use an explicit absolute `--state-root`. `--definition` must validate
and match the committed definition (or the positional check/init definition).
Init uses the first 24 hex characters of the definition digest as migration ID.
Command availability also depends on the migration direction above. In
particular, the MySQL runner assembles copy/capture/apply workers without the
PostgreSQL fencing/cutover services, and GigglesDB destinations require explicit
forward-only acceptance.

| Command | Current boundary |
|---|---|
| `check <definition.json>` | Wired offline validation/capability report. |
| `init <definition.json>` | Wired definition commit through the coordinator. |
| `assess <id>` | Offline report for PostgreSQL; MySQL performs live preflight and requires `--estimated-copy-seconds`, `--planned-catchup-seconds` and `--max-decompressed-bytes`. |
| `assess <id> --sample N` | Sampling not wired: exit 9; offline report/request retained, `sampling_performed=false`. |
| `start <id>` | Wired local-fs foreground runner; default `--until catching-up`. |
| `resume <id>` | Wired continuation, including Resume from Paused. |
| `pause <id>` | Wired active-owner request; no owner succeeds without lifecycle mutation. |
| `status <id> [--watch]` | Wired observer; watch is flushed NDJSON. |
| `verify <id> [--tables ...]` | Wired active-owner request; exit 6 with no owner. |
| `cutover <id> --deadline <dur>` | Wired active-owner request to `request_cutover`; exits 0 completed, 2 not ready or deadline, 3 invalid, 5 uncertain or breach, 6 no owner or infrastructure, 8 lost ownership. |
| `rollback <id> [--deadline <dur>]` | Generation-scoped owner request (default: configured downtime budget). Exits 0 after source activation, 2 after a pre-PONR deadline restores destination and capture, 3 for invalid state/eligibility/deadline, 5 for uncertainty or operator action, 6 for no owner/infrastructure, and 8 for lost ownership/stale generation. Admission is enabled. Status exposes the durable step, intent, fixed deadline and outcome; restart/takeover resumes before probes or finalize. |
| `finalize <id> [--drop-objects]` | Active-owner request from rollback-window, or destination-active after eligibility ended. Stops reverse capture; explicit `--drop-objects` removes installed objects on both endpoints. Exits 0 completed, 3 invalid, 6 no owner/infrastructure, 8 lost ownership. |
| `abort <id>` | Wired coordinator-only; exit 9 if journal history records any external effect; no database restoration. |
| `report <id>` | Wired safe trust/status reporting. |
| `buffer gc <id>` | Request one bounded retention pass from the active owner; reports deleted objects/bytes and retained manifest cursor. Exit 0 on success, 3 for invalid arguments, 6 for no/stopped owner or infrastructure failure, 8 for lost ownership/stale generation. |

Start/resume report `--until` choices `catching-up`,
`verified-ready` and `paused`. Ctrl-C/SIGINT and Unix SIGTERM request graceful stop.

All stdout outcomes use schema-version-1 JSON envelopes, including usage errors,
help and version. Status watch emits one envelope per line. The reported
`schema_version` is 1; capability results retain structured report data.
Envelopes contain `schema_version`, `command`, `outcome`, `exit_code`, `data` and
`problem`. A non-null `problem` provides `what`, `why` and `next_step`.

| Exit | Outcome / interpretation |
|---|---|
| 0 | `success` |
| 2 | `blocked` |
| 3 | `invalid-input` |
| 4 | `illegal-transition` |
| 5 | `recovery-required` |
| 6 | `infrastructure` |
| 7 | `internal` |
| 8 | `non-owner` |
| 9 | `not-wired` |

## Lifecycle and readiness

The intended lifecycle is `defined` -> `assessed` -> `copying` -> `catching-up`
-> `verified-ready` -> `source-fenced` -> `final-boundary-applied`
-> `destination-active` -> `rollback-window` -> `rolling-back`
-> `source-active-after-rollback`. Finalization ends in `finalized`;
a preactivation abort can end in `aborted-to-source`.

`paused`, `blocked`, `failed` and `recovery-required` retain write authority and
progress markers. This is a safety model, not proof all transitions are qualified.
Readiness regression returns verified-ready to catching-up, not a sticky ready flag.

Readiness is derived from fresh facts, including policy lag, consecutive checks,
required full validation, capture health and durable coverage. The
[runner readiness assembly](src/runner/readiness.rs) retains explicit gaps for
live producers. The runner rejects `--until verified-ready`; reaching
`catching-up` does not authorize cutover. An offline check does not establish
freshness, retention health or full validation.

## Buffer durability, retention and failure domains

The create-only object-store journal is coordinator authority; embedded
`giggles-core` is its rebuildable current-state projection. Conditional-put
failure revokes ownership; unresolved ambiguous writes prohibit further effects.
Corruption requires recovery. Do not delete journal/checkpoint objects to proceed.

| Backend | Failure-domain contract / qualification boundary |
|---|---|
| Local filesystem | Depends on configured filesystem/host. Runner uses durable fsync/startup staging audit. Host/disk loss can lose buffer and journal together; not a replicated remote failure domain. |
| S3-compatible | Requires conditional create and durable readable objects. Emulator tests do not qualify provider durability, consistency or failover. Current operational runner assembly is unqualified. |
| GCS | Requires generation-conditional create and generation-bound reads; existing JSON adapter uses these contracts. Emulator fidelity and current operational runner assembly remain unqualified. |

Inspect unfinished local staging objects; do not sweep an active writer's files.
Checkpoint recovery does not scrub every older object. Old corruption below a
valid checkpoint requires explicit full-history scrub. Retain authoritative history.

Retention is epoch-bound and requires a contiguous applied prefix and both durable
checkpoints before collection, one candidate per cadence and restart proof.
Completed ChunkRows remain pinned for authentication. Outages stop joined workers;
a stale/replaced owner must not collect. An ownership-revoking journal outage
joins workers, but the pause can remain unwritten while the journal is unavailable.
Resume requires fresh-epoch handling and rejects a replacement-owner conflict;
do not infer durable Paused from unavailable journal writes.
The [bounded retention implementation](src/runner/gc.rs) and tests do not
establish live PostgreSQL receipt-retention qualification.

WAL retention is separate from buffer GC. A stalled slot can retain source WAL.
Configured budgets do not prove healthy retention or server headroom. Production
WAL observations remain disconnected today; no live automatic WAL-safety guarantee
is claimed. Do not advance acknowledgments or discard required coverage merely
to relieve pressure. Coverage loss requires an explicit blocked/recovery decision.
Treat WAL headroom and slot retention as live operational checks; configured
budgets alone do not establish a safe server stop/ack policy.

## Current PostgreSQL types and keys

PostgreSQL catalog adapters support built-in bool, integers, numeric, text, varchar,
bpchar, bytea, uuid, date, time, timetz, timestamp, timestamptz, interval, json,
jsonb and their built-in arrays. The decoder preserves numeric scale, temporal
infinities, array dimensions/lower bounds and NULLs. Both endpoints need checked
UTF8 server/client encoding; their type identities are qualified independently.
Enum, domain, extension and unsupported built-in types block. Floats and their
arrays block because text capture cannot qualify arbitrary NaN payload preservation.
No lossy fallback is claimed. Preparation blocks selected generated columns; exclude and
recompute them rather than assume generated-value equivalence.

Keys must be non-null, unique, immediate, valid and ready, with old tuples available
through DEFAULT primary identity, USING INDEX identity or FULL. Only qualified
built-in default btree opclasses/families are supported. Typed range ordering
supports bool, int2/int4/int8, bytea, uuid, date, time, timestamp and timestamptz,
including infinities, composite keys and mixed direction. Text/collation-sensitive,
numeric, float, array, interval, timetz, JSON and JSONB ordering blocks. Supported
value types are not automatically supported key types. Keyless tables need a key
or explicit exclusion.

Partial-column adapters check null/default/generated/identity evidence. Excluded required
destination columns need a default, generation or identity. Publication column lists
and end-to-end excluded-column unreadability remain unqualified.
Filtering decoded output does not prove excluded bytes never crossed the connection.

## Security and operator responsibilities

Require TLS and an explicit CA reference on every network connection outside
explicit local-test/emulator adapters. Trust errors stop work. Trust summaries
expose configuration/reference kind, not CA identifiers or certificate verification.
CLI output recursively redacts CA references; committed journal references remain
digest-bound. Secret **values** must
never enter journal, local state or diagnostics.

The plan assigns separate least-privilege roles: source capture needs REPLICATION,
SELECT on in-scope tables and publication ownership; fencing needs ALTER ROLE,
scoped GRANT/REVOKE and `pg_signal_backend`; destination apply needs its required
writes; verification is read-only on both endpoints. Preflight WAL measurement
also requires `GRANT EXECUTE ON FUNCTION pg_catalog.pg_ls_waldir() TO <preflight_role>`
in each endpoint database. This measures allocated WAL; no `pg_monitor` grant is needed. Exact deployment grants,
over-broad-role warnings, hook isolation and whole-run secret sweeps need live
qualification. This README does not certify all planned security gates exercised.

Superusers, owners and out-of-scope principals can bypass role fencing.
Acknowledgment does not prevent writes. DDL drift, source identity and retained
history changes are safety boundaries. Do not restore source writes after
destination activation without a qualified rollback procedure/authority decision.

## Connection poolers: planned, unqualified

The design expects PgBouncer or similar to retain server connections and reconnect
after `pg_terminate_backend`; reconnects should fail under NOLOGIN. Clients see
errors, counting as application interruption. The fence must be proven in both
session and transaction pooling modes. These are planned requirements;
pooler behavior was not qualified by this work.

## Explicit bounds and residual risks

The local profile is limited to at most 1 GB; no larger-scale qualification is
claimed. Coordinator core limits are a 16 MiB envelope and 64 KiB row. Admission
allows 12 MiB estimated state and 60 KiB charged row payload. Current-state budgets
are 12,000 chunks/4 MiB, 12,000 verifier leaves/6 MiB, 1,024 exceptions/512 KiB,
64 active effects/512 KiB, 32 progress streams/64 KiB, and 512 KiB each for definition
and saved privileges. Definitions/privileges use 24 KiB fragments. These are not
throughput guarantees.

Residual risks include privileged fence bypass, pooler/client retry behavior,
managed-PG privileges, emulator/provider differences, object-store latency during
cutover, DDL drift, WAL exhaustion and unqualified live retention/recovery
interactions. Ordinary local tests do not substitute for real-app, chaos and
independent-history gates.

## What is not claimed

- Zero downtime: the design targets measured minimal interruption.
- Qualification beyond the local profile or above 1 GB.
- Arbitrary connector pairs or full CLI assembly for the component-only directions above.
- Production cloud object-store, managed-PG or cloud-failover qualification.
- Full live PG16/17/18 migration, cutover, rollback or pooler qualification from
  the checked-in component tests and research records alone.
- Verified-ready while default production collectors are absent.
- Source-side unreadability of excluded columns from adapter filtering alone.
- Safe side effects merely because a command parses or a definition validates.

## Schema changes during a migration

Milestone 1 prohibits `CREATE INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY`,
`REINDEX CONCURRENTLY`, and `ALTER TABLE ... DETACH PARTITION CONCURRENTLY` on
in-scope tables. Quiesce schema changes before starting and throughout migration.

Source preflight reports named invalid/unready indexes, active index builds and
pending partition detaches. Slot setup fingerprints scoped table catalogs
immediately before and after slot creation; any difference or hazard fails
closed. The accepted 32-hex baseline is journaled durably. Readiness watermarks
and the final cutover marker repeat the fingerprint and hazard probe. Drift,
hazards or invalid fingerprints set a durable sticky blocker with the reason, observed
value and poll point. It survives restart and prevents apply admission,
readiness and cutover; `skedaddle status` exposes it and recovery instructions.

Failed probes fail the current attempt without persisting a blocker. A migration
started before this version has no stored baseline and refuses to resume; restart
it from a fresh snapshot.

Recovery: quiesce schema changes, resolve the named hazards, and start a new
migration from a fresh snapshot. Returning catalogs to the baseline does not
clear a blocker. There is no re-baselining. Any scoped drift currently blocks,
including transactional DDL captured by the end trigger (limitation F10).
Polling can miss transient changes that leave no catalog difference between
polls; it cannot identify the first affected commit. A `ddl_command_start`
guard is a planned follow-up, and is not installed in milestone 1.

The operational fingerprint excludes roles, ownership, ACLs, publications and
Skedaddle administration. Relation OIDs intentionally bind table identity so
that drop/recreate blocks; storage rewrites alone do not change the hash.

### Refresh security and residual risk

Ordinary coordinator refresh uses a boxed, process-local authenticated snapshot,
never the local SQL projection, bound to the journal namespace, epoch, sequence,
head digest and checkpoint-index identity. It rereads the cached anchor and index
head and authenticates the suffix (including semantic and object checks) before
syncing locally. A failed sync never publishes the candidate snapshot. Offset
listing detects gaps without reading historical entries; backends may implement
that listing by scanning metadata internally.

Tampering with an old already-verified immutable entry is **not** detected on
every refresh. Acquisition/takeover, checkpoint publication/rebase, recovery,
reverse-authority producer verification and discontinuities retain full loads.
Every five minutes of refresh activity a full load plus raw-history scrub runs;
`Coordinator::with_full_refresh_interval(Duration)` configures this bound (zero
scrubs on every refresh). No background timer runs while
idle. Explicit `Journal::scrub` retains its full-history integrity check.
Periodic scrubbing requires retained raw history; archiving/removing that history
will fail closed at the next periodic scrub. Checkpoint recovery itself retains
its existing ability to recover an archived prefix. No journal wire format or
persisted state layout changes.
