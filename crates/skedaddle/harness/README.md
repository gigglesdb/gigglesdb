# Contributor harness

The public offline CLI check is in the [Skedaddle README](../README.md#quick-start).
This guide covers the repository's Windows/Docker qualification environment.
Read the repository [agent guide](../../../AGENTS.md) and machine-local settings
before running Cargo work; those settings define build slots, cache paths and
the work root. The current harness requires `J:/gigglesdb-work/` and fixed
sccache paths; it is not a portable installation prerequisite for the CLI.

Run from the repository root with Docker available and the pinned images in
`images.lock`. Choose a fresh task directory and keep fixture data at or below
1 GB. Run the disk guard before starting a service campaign:

```powershell
$taskRoot = 'J:/gigglesdb-work/skedaddle-' + (Get-Date -Format yyyyMMdd-HHmmss) + '-' + $PID
crates/skedaddle/harness/run.ps1 guard -TaskRoot $taskRoot
crates/skedaddle/harness/run.ps1 p2 -TaskRoot $taskRoot
crates/skedaddle/harness/cleanup.ps1 -Check -TaskRoot $taskRoot
```

`p2` exercises coordinator/backend infrastructure, not a complete migration.
Other phases are `p2-backends`, `p3`, `linux-fs`, `mutants`, `pg-matrix`,
`spanner-emulator`, `mysql80` and `mysql84`. Mutation runs require exclusive
access to the source they mutate. See the [PostgreSQL TLS/SCRAM matrix](pg-matrix.md)
for the PG16/17/18 campaign and its native-client prerequisite, and the
[MySQL fixture guide](../tests/fixtures/mysql/README.md) for capture regeneration.
Emulator and environment-gated tests do not establish production qualification.

The wrapper sets `CARGO_BUILD_JOBS=4`, `CARGO_INCREMENTAL=0`, fixed shared
sccache settings, and task-local TEMP/TMP, Cargo home and scratch paths. When
`CARGO_TARGET_DIR` is unset it uses `<TaskRoot>/target`. For repeated work,
reuse the lane's stable source/target locations to retain cache hits. Never
share a target directory between concurrent builds. Every Cargo invocation
must use the build-slot wrapper and coordinator lock required by the agent guide.

For direct Cargo work, set these values from local settings before invoking
the required build-slot wrapper:

```powershell
$env:CARGO_TARGET_DIR = '<stable-lane-target>'
$env:TEMP = "$taskRoot/temp"
$env:TMP = "$taskRoot/temp"
$env:SKEDADDLE_TEST_ROOT = "$taskRoot/test-root"
$env:RUSTC_WRAPPER = '<sccache-executable>'
$env:SCCACHE_DIR = '<work-dir>/sccache-cache'
$env:SCCACHE_CACHE_SIZE = '100G'
$env:CARGO_INCREMENTAL = '0'
$env:CARGO_BUILD_JOBS = '4'
New-Item -ItemType Directory -Force -Path $env:TEMP | Out-Null
```

The harness checks host/Docker disk headroom, uses ephemeral loopback ports
and labels resources `skedaddle.test=<run-id>` in project `skedaddle-<run-id>`.
Normal teardown is scoped to the run. After interruption, use the exact run ID
from its owner record and the same task root, then check for leftovers:

```powershell
crates/skedaddle/harness/cleanup.ps1 -RunId <run-id> -TaskRoot $taskRoot
crates/skedaddle/harness/cleanup.ps1 -Check -TaskRoot $taskRoot
```

Unscoped teardown is rejected. Never prune unrelated Docker resources or remove
another run's files. Preserve small logs/reports and remove only your task's
regenerable bulk after its processes stop. Existing evidence stays in place.
