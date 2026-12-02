<p align="center"><img src="../../brand/nunya-boulder.svg" alt="Nunya Boulder logo" width="360"></p>

**Documentation:** [Nunya site](site/index.html) | [Quickstart](site/docs/quickstart.html) | [Reference](site/docs/index.html)

# Nunya

Nunya gives AI agents a separate database entry point that replaces protected values with session-scoped tokens for approved lookups and writes. Applications keep their existing direct database connections and drivers.

**Isolation is required:** block agents from direct database access and keep upstream credentials private. Unanalysable operations fail closed.

**Status:** Supports PostgreSQL, Spanner PGAdapter and native Spanner routes. Fresh local setup uses Tokenize defaults. Legacy policies can expose unlisted columns. See [policy defaults](#policy-defaults).

Part of the GigglesDB project: [GigglesDB](../../README.md).

## What the agent sees

This demo uses the PostgreSQL harness and its legacy Show-default [example policy](examples/policy.toml). Email is tokenized, phone is masked, and `id` and `country` are plain. After completing the [PostgreSQL setup](#postgresql-deploy-once) and loading its session environment, run this with Python and Psycopg 3 installed:

```python
import psycopg

with psycopg.connect() as conn:
    row = conn.execute(
        "SELECT id, email FROM customers WHERE id = %s", (3,)
    ).fetchone()
    print(row)  # Illustrative: (3, 'tok_email_...')
    token = row[1]
    rows = conn.execute(
        "SELECT id, country FROM customers WHERE email = %s", (token,)
    ).fetchall()
    print(rows)  # [(3, 'US')] with the seeded harness data
```

The printed token is illustrative. The code binds the actual returned token in the same access session. Reconnects preserve its scope. A new isolated scope needs fresh tokens. See the [walkthrough](site/docs/walkthrough.html#read) and [driver checks](harness/drivers/psycopg_check.py).

## Start here

| Goal | Start here |
| --- | --- |
| Build the gateway | [Install from source](#install-from-source) |
| Try PostgreSQL with seeded data | [PostgreSQL setup](#postgresql-deploy-once), then [connect](#postgresql-connect) |
| Try native GoogleSQL | [Spanner emulator setup](#start-with-the-spanner-emulator) |
| Deploy remotely or through PGAdapter | [Configuration](site/docs/configuration.html), [Spanner](site/docs/spanner.html) and [security](site/docs/security.html) |

## Install from source

Both routes use the same `nunya` binary. From `crates/nunya`, build with Rust and Cargo, then put `target/release` on PATH:

```sh
cargo build --release
```

The build needs libclang/LLVM because `pg_query` uses bindgen. On Windows, set `LIBCLANG_PATH` to the LLVM bin directory before building, for example:

```powershell
$env:LIBCLANG_PATH = "C:\Program Files\LLVM\bin"
```

A [container build](#container-or-service) is also available.

## Quick start

Deploy once, provision a principal, then connect through an access session. See [configuration](site/docs/configuration.html) for other deployment options.

### Start with the Spanner emulator

Start the [local Spanner emulator harness](site/docs/spanner.html#emulator). In a private directory, save this as `nunya.toml`.

```toml
[spanner_native]
database = "projects/test-project/instances/test-instance/databases/gsql"
emulator_endpoint = "http://127.0.0.1:9010"
```

Start the gateway.

```sh
nunya serve --config nunya.toml
```

On a fresh local start, Nunya creates `state/root.key`, `state/operator.secret` and a version 2 `policy.toml` with `default = "tokenize"`. The management listener defaults to `127.0.0.1:6481` and native Spanner listens on `127.0.0.1:6433`. The root key comes from `root_key_file` when configured, then `NUNYA_ROOT_KEY` if set, then `state_dir/root.key`. On Unix, Nunya creates the state directory with mode `0700` and the generated credentials with mode `0600`. On Windows, `root.key`, `operator.secret` and the state directory inherit their parent directory's ACL. Keep configuration and state where only the service account can read them, such as under its user profile. Tighten the ACL before using a shared location such as `C:\ProgramData`.

**Upgrading.** A config without `[management]` gets a loopback management listener on `127.0.0.1:6481`. Set `[management] listen` to move it. If the store has no administrator and the config has none, the next local `serve` creates the `operator` administrator with `<state_dir>/operator.secret`.

In another terminal in the same directory, provision the agent and acquire a session.

```sh
nunya principal create reporting-agent --kind agent --generate-secret --secret-out principal.secret
nunya principal grant reporting-agent --route spanner-native=read-only
nunya session acquire --principal reporting-agent --principal-secret-file principal.secret --route spanner-native --ttl 1h
```

Use `nunya session env` for `NUNYA_SPANNER_BEARER`, `NUNYA_SPANNER_ENDPOINT` and `NUNYA_SPANNER_DATABASE`. These configure a native client. Configure your Spanner gRPC client to connect to that endpoint and send the bearer as `Authorization: Bearer ...` metadata. The [native authentication guide](site/docs/spanner.html#authentication) shows the request format.

For a first read against the seeded emulator, submit `SELECT Email FROM Customers LIMIT 1`. With the fresh Tokenize policy, the result is an opaque token. Reuse that returned STRING as named parameter `@email` in `SELECT Email FROM Customers WHERE Email = @email`. The same session returns the same token. The [Spanner guide](site/docs/spanner.html#native) covers client requests and supported RPCs. Ordinary analytics on `Id` or `Country` require explicit Show rules under this fresh policy. The PostgreSQL demo above uses its legacy example policy.

### PostgreSQL: deploy once

Start the [local PostgreSQL harness](#local-harness) for a seeded `app` database. Copy [`examples/nunya.toml`](examples/nunya.toml) and [`examples/policy.toml`](examples/policy.toml) into a private configuration directory. The config points to that harness on loopback port 16432. This example policy uses legacy Show defaults: mark every sensitive column before exposing the gateway. For another database, set its upstream host, port, role and database and write a matching policy.

Set `password_file = "upstream.password"` under `[upstream]`. In the private directory, use `umask 077` on Unix or a private ACL on Windows. In Bash, write the upstream password and start Nunya.

```sh
printf '%s\n' 'your-upstream-password' > upstream.password
nunya serve --config nunya.toml
```

Use `nunya-harness-only` for the isolated local harness. For Windows file creation commands, see the [site quickstart](site/docs/quickstart.html#deploy). Keep serve running. Use verified TLS for remote database traffic. Management requires TLS off loopback. Preserve the private state directory across restarts.

### PostgreSQL: provision an identity

In a second trusted terminal in the private configuration directory, create the agent principal and grant read-only access.

```sh
nunya principal create reporting-agent --kind agent --generate-secret --secret-out principal.secret
nunya principal grant reporting-agent --route postgres=read-only
```

The create command prints the principal ID and saves the generated agent secret to the new `principal.secret` file. On Unix, the [administrator socket](site/docs/configuration.html#management) can also provision identities.

### PostgreSQL: connect

For this example, select a fresh helper state directory with `export NUNYA_HOME="$PWD/session-home"` in Bash or `$env:NUNYA_HOME = Join-Path $PWD 'session-home'` in PowerShell. Acquire an access session into the default context using the agent's management credential.

```sh
nunya session acquire --principal reporting-agent --principal-secret-file principal.secret --route postgres --ttl 1h
```

Load the session environment and connect with plain `psql`. In Bash:

```sh
eval "$(nunya session env)"
psql
```

In PowerShell:

```powershell
nunya session env --format powershell | Invoke-Expression
psql
```

The exports supply `PGDATABASE`, `PGHOST`, `PGPORT`, `PGUSER` and `PGPASSWORD`. The database user has the form `session:ID` and the password is the session secret. Keep the principal and upstream credentials in the trusted environment. Without a principal secret, `nunya session env` uses the locally unexpired stored session and notes that it skipped server revalidation. Protect the helper's `sessions.json` in the per-user state directory, or the directory selected by `NUNYA_HOME`.

The default route is `postgres`. Connection details come from the advertised listener. For container port mappings or NAT, set `advertise_host` and `advertise_port` in [configuration](site/docs/configuration.html#gateway) or use `--pg-host` and `--pg-port` as per-session acquisition overrides.

Reconnects and renewals preserve the persisted token scope, so equal values in the same domain keep equal tokens across connections. `nunya session show` displays public details; `nunya session renew` renews access, and `--rotate` rotates the credential while keeping the scope. Use `nunya session acquire --isolated` to create a separate scope in a new context, then `nunya exec --context <that context>` to use it. If a stored session has ended, the helper requires `--new-scope` before replacement; obtain fresh tokens for the new scope. Default lifetimes are 8 hours absolute and 1 hour idle. Shorten them with `[session] max_lifetime`, `idle_timeout`, or a shorter acquisition `--ttl`.

Revoke while the service is still running, then stop it with Ctrl-C:

```sh
nunya session revoke --principal-secret-file principal.secret
```

Revocation or expiry ends active work and closes PostgreSQL connections. NY011 reports that access ended; NY012 reports a forwarded write whose outcome was not observed. Reconcile an uncertain write before retrying; Nunya never replays it. See [operations](site/docs/operations.html) for revocation, private-network reachability and recovery, and the [reload settings table](site/docs/configuration.html#reload) before changing a running service. A state restore can bring back revoked sessions: revoke all sessions or disable affected principals before serving traffic after any restore.

## Service behavior

`nunya serve --config <path>` starts the configured routes and snapshot refresh; the service also starts the admin endpoint. Upstream TLS supports `disable`, `require` (encrypted, accepts any certificate), and `verify-full` (hostname verification against `ca_file` as the only trust root). Set `upstream.dialect` to `postgres` (default) or `spanner-pg` for Google PGAdapter. `max_connections` defaults to 256 and permits 1 through 10000 concurrent agent connections. Admin `POST /reload`, Unix SIGHUP and optional `policy_watch_ms` (100 through 3600000) re-read the config first, then attempt policy files independently; file watches wait for two identical consecutive changed reads, and a policy watch also re-reads config. Invalid config reloads apply nothing; restart-only changes are ignored with warnings while reloadable settings apply, preserving tokens, counters and valid sessions. Check the config and per-route policy outcomes in `GET /status`, including `restart_pending`, rather than relying on the reload response; see [reloadable and restart-only settings](site/docs/configuration.html#reload). Failed or unsafe snapshot refreshes retain the old snapshot until its age causes NY008 refusals. Ctrl-C or SIGTERM stops accepting and allows sessions up to 30 seconds to drain.

## Threat model

Counts of shared values remain visible, including equality relationships within a token domain and scope. Protect principal and session secrets, root keys, state files and logs using filesystem permissions. Plaintext mode is only appropriate on a trusted local network. See [security](site/docs/security.html) and [limitations](site/docs/limitations.html) for the full boundary.

## Policy defaults

Fresh local `serve` setup creates `policy.toml` beside the config when no policy path is specified. It uses `version = 2` and `default = "tokenize"`. Supported unlisted scalar columns receive separate persisted private domains. They do not automatically share equality across columns. Unsupported types return SQL NULL. JSON/JSONB is withheld unless path rules release selected content. Explicit Show rules release plaintext. Explicit blind or masked rules select their declared treatments.

For PostgreSQL, default tokenization supports text/varchar/char, int4/int8, UUID, date, timestamp and timestamptz. Unlisted smallint, Boolean, numeric, bytea, enum, array and other unsupported types are masked. Native Spanner maps supported STRING, INT64, DATE and TIMESTAMP scalars to the same treatment model. Missing or unsafe identity bindings withhold values. See [policy types and defaults](site/docs/policy.html#structure) for details.

Legacy policy files without `version` use Show defaults, as does v2 `default = "show"`: ordinary unlisted columns are plain. This includes the supplied PostgreSQL example policy and the policy fragment below. Generated columns and views still inherit protection from their inputs as described in the [policy reference](site/docs/policy.html#generated-columns). Changing an existing deployment to Tokenize is an explicit policy migration. Startup does not overwrite its existing policy.

## Per-route policies

Each route accepts its own `policy` path; relative paths resolve against the configuration file's directory. The optional top-level `policy` is the fallback for routes without their own key:

```toml
policy = "policy.toml"          # optional fallback for routes without their own

[upstream]
policy = "pg-policy.toml"       # PostgreSQL route validates only against the PG catalog
# ...

[spanner_native]
policy = "spanner-policy.toml"  # native Spanner route validates only against its catalog
# ...
```

These are configuration fragments. Add the remaining route settings. Without a service-level or route-level path, local `serve` uses `policy.toml` beside the config and creates the Tokenize default file if missing. An explicitly configured policy path must already exist. It is never generated or overwritten. Unknown keys are refused. To use the old single-policy behavior, point both routes to the same file, directly or through the fallback. Files with the same canonical path form one reload unit. `policy_watch_ms` stays top-level and applies to every file. Each route validates its policy only against its own catalog, including during `nunya policy check`, so a column present on only one route can be protected there.

| Per route | Shared by the service |
| --- | --- |
| Column treatments, domain definitions and tokenize limits, `snapshot_max_age_ms`, validation, reload outcome and policy revision | Read log (must match), state store, sessions/principals and explicit-tokenize counters |

Principal tokenize counters are keyed by principal and domain name: the same domain name on two routes shares a count. Each route enforces its own limit against that count, and whichever route opens a principal window sets its length. Per-session counters belong to one session, which belongs to one route. Use different domain names to keep route counters independent.

Every file must name the same `[readlog]` sink for statement, lifecycle and management records; startup refuses a mismatch with `policy files name different read logs`. With multiple policy files, a reload that changes the sink is rejected for that file. To move the log, update all files and restart. A single shared file may still change the sink on reload.

`policy_revision` is the SHA-256 of the route's own policy file. Statement records and management session views carry the session route's revision. Management `GET /v1/status` returns `policy_revisions`, an object mapping route IDs to revisions (null if unavailable), with the legacy `policy_revision` field present when one route exists or all routes share one revision, for older clients; `config_revision` identifies the last applied config file independently of policy revisions. Admin status fields and route-labeled metrics are documented in [operations](site/docs/operations.html#reload).

## Policy reference

This is a legacy Show-default policy fragment, matching the PostgreSQL demo. For v2 Tokenize policies, keep read-log and snapshot-age settings in service configuration. See the [full policy reference](site/docs/policy.html).

```toml
snapshot_max_age_ms = 60000
[readlog]
sink = "stdout"
[domains.email]
tokenize = "on"
tokenize_limit_per_session = 20
tokenize_limit_per_principal = 200
tokenize_principal_window = "24h"
[[column]]
table = "public.customers"
name = "email"
blind = "email"
[[column]]
table = "public.customers"
name = "phone"
masked = true
placeholder = "[hidden]"
```

An explicit column rule selects one treatment: `show = true`, `blind = "domain"` or `masked = true`. Masking returns `placeholder`, or SQL NULL when omitted. Placeholders require textual columns. Domain names start with a lowercase letter and contain lowercase letters, digits or underscores, up to 31 characters.

Explicit plaintext tokenization with `nunya_tokenize` defaults to `off` for declared domains. Enabling it requires per-session and per-principal limits and a principal window. The principal limit must be at least the session limit, and the window persists across reconnects, new sessions and restarts. A declared `range` must contain at least 2^20 values and fit every participating column's type. Columns sharing a domain need compatible types and ranges. See [domain settings](site/docs/policy.html#domains) and [tokenization limits](site/docs/policy.html#limits).

Policies validate against the actual upstream schema, including dependent objects. `nunya policy check` runs the same validation as first startup. PostgreSQL triggers and RLS are trusted upstream code and produce startup advisories. RLS runs under the upstream role and can depend on protected values. Catalog analysis covers explicit USING/WITH CHECK references, not called routine bodies. Operators must protect destinations of trigger copies or derived values, including audit tables and external sinks. Nunya enforces output treatments rather than arbitrary upstream side effects. See [schema validation and the trust boundary](site/docs/policy.html#validation). Generated columns without their own rules inherit protection from their inputs. See [generated columns](site/docs/policy.html#generated-columns).

By default, a key, unique index, foreign key, check or exclusion constraint involving a masked column restricts every constituent column, including shown ones, to NULL, DEFAULT, omission or a bare server-side generator such as `gen_random_uuid()`, `nextval('sequence')` or `GENERATE_UUID()`. NULL-equal keys and unique indexes also refuse NULL, DEFAULT and omitted values. Spanner `NULL_FILTERED` indexes avoid that NULL-equal restriction. An operator can set `allow_masked_key_writes = true` on an explicit masked column rule to accept that column's constraint disclosure. Every masked participant must opt in separately, including generated keys and their protected sources. The exception grants no general read or write access and leaves other checks intact. See [masked-key writes](site/docs/policy.html#masked-key-writes) for disclosure risks, identity repair and schema-change limits.

Blind-column writes remain constrained by domain compatibility. Tokens pass through keys only when their blind columns share a domain. Foreign-key pairs must match treatments: shown, or blind in the same domain. Deleting or rekeying referenced rows requires those same pairings, so a write cannot confirm a guess of a protected value. The masked-column opt-in does not waive blind-domain restrictions or unresolved foreign-key checks. `policy check` and `serve` warn about constrained columns. See [constrained columns](site/docs/policy.html#constrained-columns).

Explicit `[[column]]` rules apply only to tables. View columns inherit protection from the base columns in their analysed definitions; PostgreSQL materialized views follow the same rule. A view cannot take its own `show`, `blind` or `masked` column rule. See [views and materialized views](site/docs/policy.html#views).

The read-log sink is required. Use `sink = "file"`, `path = "read.log"` and optional positive `max_bytes` (default 100 MiB) for a rotating file. One principal cannot flood the log to rotate away its own earlier reads: records keep at most 4096 bytes of statement text, refusals beyond `refusal_burst_bytes` / `refusal_bytes_per_second` (capped at a quarter of the principal quota, so a refusal flood is coalesced before it can spend the quota) are only counted in `refusals_suppressed` summaries, each principal has a `principal_bytes_per_day` quota (default `max_bytes * max_files / 4`; NY009 when spent), and rotation keeps files younger than `min_retention_s` (default 1 day) up to a hard stop at twice `max_files`. Size `max_bytes * max_files` above principals times quota; limits are per replica. See [read-log flood limits](site/docs/operations.html#flood). Relative log paths resolve against the policy directory. Snapshot maximum age defaults to 60000 ms. Unknown policy keys are errors. On PostgreSQL, Spanner PG and native Spanner, statement text removes caller literals and comments before storage and fingerprinting, including refused queries. Quoted identifiers are redacted conservatively; backslash-containing text and text that cannot be safely tokenized use a fixed redacted label. Bound parameter values are omitted. Read logs still contain SQL structure, unquoted identifiers and released tokens; restrict access.

PostgreSQL blind UUID, date, timestamp and timestamptz equality and writes require token bind parameters, such as `uid = $1::uuid`. Literals for these types are refused with NY002, including implicit and explicit casts. Use unmodified tokens from the active session. Blind date, timestamp and timestamptz values now return authenticated `tok_...` text (PostgreSQL OID 25; native Spanner STRING), preserving exact microseconds through JavaScript string roundtrips. Bind these as strings, never JavaScript Date values; ORM result fields must be strings. Temporal parameter and write values are authenticated before restoring their original upstream date/timestamp type. Old temporal FPE tokens are refused: reconnect and read or tokenize fresh values after upgrading. Durable state, policies, scope keys and non-temporal tokens are unchanged. Integer and UUID typed tokens still have no authentication marker. Parameter casts must preserve the column type without precision/length modifiers or arrays; conversions are refused with NY002. Numeric, citext and enum columns remain unsupported as blind policy targets. See [SQL support](site/docs/sql.html#token-casts).

## Error codes

| SQLSTATE | Message |
| --- | --- |
| NY001 | token used outside its domain |
| NY002 | operation not allowed on a blind column |
| NY003 | token not valid in this session |
| NY004 | statement could not be fully analysed |
| NY005 | masked column used in an expression |
| NY006 | statement kind not allowed through the gateway |
| NY007 | tokenize limit reached |
| NY008 | schema snapshot is stale |
| NY009 | read log unavailable (also: read log quota exhausted for this principal; read log full) |
| NY010 | protocol feature not allowed through the gateway |
| NY011 | access session ended |
| NY012 | write outcome unknown |

A `CASE` expression with a blind result branch gives `NY002`, including when its branches use different blind domains or mix blind and plain values. `UNION`, `INTERSECT` and `EXCEPT` mixing blind domains or blind and plain outputs give `NY001`; equality comparisons between blind columns in different domains also give `NY001`. See [SQL support](site/docs/sql.html#blind) and the [error reference](site/docs/errors.html) for examples and recovery, including interrupted work and uncertain writes.

## Container image

Run the **Nunya image** workflow manually in GitHub Actions to build and push
`ghcr.io/gigglesdb/nunya:sha-<short sha>` for `linux/amd64`. Default-branch builds
also receive `latest`; the optional `tag` input adds a release tag such as
`0.1.0`. Set `push` to false for a dry run that loads and smoke-tests the image
without publishing it. The workflow summary records the image reference and
digest, and every build runs the image with `--help`.

## Container or service

Build from the repository root using `docker build -f crates/nunya/Dockerfile -t nunya .`. The image runs as uid 10001 and exposes port 6432. Mount a read-only configuration directory at `/etc/nunya` and a writable state directory owned by uid 10001 at the path configured by `state_dir`. Mount secret and TLS files read-only with permissions that let that uid read them. Set `[tls]` `cert_file` and `key_file` for agent TLS. Without TLS, plaintext is the default only when every agent listener binds to loopback; other addresses require explicit `allow_plaintext = true`. The admin address defaults to loopback port 6480; keep it private. Its `GET /health`, `GET /metrics`, `GET /status` and `POST /reload` routes have no authentication.

For a service, use a dedicated unprivileged account, a private configuration directory, and a writable private state directory. Run `nunya serve --config /etc/nunya/nunya.toml`. Exit 0 means clean shutdown; exit 1 means a configuration or service error.

## Local harness

`bash harness/run.sh --work-root /path/to/private/work` starts PostgreSQL 16, 17 and 18, waits for health checks, and removes containers and volumes on exit. Press Enter to stop. Host ports are 16432, 17432 and 18432; change the config port to select a version. Use `NUNYA_UPSTREAM_PASSWORD=nunya-harness-only` and a freshly generated `NUNYA_ROOT_KEY`. Seed credentials are for isolated local tests only. It uses the official `postgres:16-alpine`, `postgres:17-alpine` and `postgres:18-alpine` images. Each run creates a unique subdirectory under the work root for logs, data and temporary files.

`bash harness/run.sh private --work-root /path/to/private/work` runs the private-network, session, driver, restart, revocation and expiry checks against PostgreSQL 18.6. The database stays on the private container network; the gateway publishes loopback PostgreSQL port 26432 and management port 26481, overridable with `NUNYA_PG_PORT` and `NUNYA_MGMT_PORT`. Set `NUNYA_EXE` (or `--nunya-exe`) to the host binary, `NUNYA_PYTHON` to the Python executable and `NUNYA_JDBC_JARS` to the JDBC dependency directory. The private runner uses `build-linux.sh` unless `--linux-bin` supplies a Linux binary; that build helper accepts `NUNYA_BUILD_WRAPPER` as an optional command prefix for its Docker build invocation. The top-level runner delegates these settings to its helpers. Private mode exits after its scenarios and removes its Compose resources.

`bash harness/run.sh spanner --work-root /path/to/private/work` starts the Spanner emulator and PGAdapter harness and waits for Enter before cleanup. See the [driver guide](site/docs/drivers.html#harness) for private-harness prerequisites and the [Spanner guide](site/docs/spanner.html) for route setup.

## Spanner

Use the PostgreSQL route through PGAdapter with `upstream.dialect = "spanner-pg"`,
or expose the native GoogleSQL gRPC route:

```toml
[spanner_native]
database = "projects/my-project/instances/my-instance/databases/my-database"
# For a trusted local emulator:
# emulator_endpoint = "http://127.0.0.1:9010"
# snapshot_refresh_ms = 30000
```

For unresolved exact composite foreign keys, the PGAdapter route optionally reads
`SHOW DATABASE DDL` over the same configured upstream connection to prove column
pairings. PGAdapter's upstream identity needs `spanner.databases.getDdl`; no new
Nunya SDK, credential or IAM configuration is used. Unsupported, denied or
unreadable DDL leaves conservative catalog/type coverage in place; required
catalog failures still reject the snapshot. This internal read does not expose
DDL through schema discovery. See the [PGAdapter operator guide](site/docs/spanner.html#pgadapter)
for the verification command and access requirements.

The native route can run alone (omit `[upstream]` and top-level `listen`) or beside
the PostgreSQL route. At least one route is required. Both share the root key,
durable session store, principals and inbound TLS certificate/key files; each
route may select its own policy. `policy check` validates each route's policy
against its own catalog. Admin reload and Unix SIGHUP attempt each distinct file
independently; routes sharing one file reload together after validation against
all their catalogs. Native catalog snapshots still refresh periodically.

Agents supply `Authorization: Bearer nunya.session:REPLACE_WITH_SESSION_ID.REPLACE_WITH_SESSION_SECRET` metadata
using access-session credentials. Principal credentials authenticate only to the
management API. Pass GoogleSQL tokens as query parameters; literals are never
decrypted. `PartitionQuery` and `PartitionRead` RPCs are refused; read-only
sessions also refuse DML, Commit with mutations and BatchWrite.
For default-schema policy tables, use the leading-dot form `table = ".Customers"`.

Production native upstreams use Google credentials and HTTPS (the default endpoint
is `https://spanner.googleapis.com`; `endpoint` can select a trusted HTTPS endpoint).
For a trusted local emulator, set `emulator_endpoint` to its `http://host:port`
address or set `SPANNER_EMULATOR_HOST` to `host:port` before running `nunya serve`.
An explicit endpoint wins. The emulator uses plaintext without Google credentials.
The database still needs the full resource path above. Agent listeners default to
plaintext when they all bind to loopback and `[tls]` is absent.

GoogleSQL IN UNNEST(@values) and IN UNNEST([@a, @b]), including NOT IN, use element-wise token equality for blind columns; plaintext, mixed-domain tokens, masked inputs, and UNNEST of columns or subqueries remain refused. PostgreSQL/PGAdapter IN lists are supported; blind = ANY(array_parameter) remains refused because its wire codec does not decode token arrays.

GoogleSQL also analyses GET_NEXT_SEQUENCE_VALUE(SEQUENCE sequence_name), TO_JSON_STRING, ARRAY_LENGTH, COUNTIF, TIMESTAMP_ADD/SUB and OFFSET/SAFE_OFFSET/ORDINAL/SAFE_ORDINAL subscripts. Transformations require plain inputs. COUNTIF conditions use WHERE rules. JSON_QUERY_ARRAY projections use the same JSON path filtering as JSON_QUERY; protected arrays cannot be measured or ordered. The mutation sentinel spanner.commit_timestamp() is server-generated only for TIMESTAMP columns.

GoogleSQL JSON_VALUE, JSON_QUERY and JSON_QUERY_ARRAY on SHOW JSON columns without path rules return plain results. JSON_VALUE leaves can be grouped and ordered when the column is SHOW or an explicit Show path rule permits the leaf. Masked/blind JSON without rules and protected or unlisted Tokenize paths remain refused in grouping and ordering.

Spanner SQL accepts a checked subset of optimizer hints (`@{...}` in native
GoogleSQL, `/*@ ... */` in Spanner PostgreSQL). `FORCE_INDEX` permits `_BASE_TABLE`
or an ordinary index whose complete effective ordering key (including implicit
primary-key suffix columns) is Show in the effective policy; protected or unknown
keys, MERGE_JOIN, and ordering optimizations are refused. Lock hints require write
admission. Accepted hint bytes are forwarded unchanged. Every PostgreSQL-wire route
refuses `/*+ ... */` optimizer comments (including pg_hint_plan hints) anywhere in
a statement with NY004. Plain PostgreSQL routes also refuse `/*@ ... */` hints;
ordinary comments remain accepted. See [SQL support](site/docs/sql.html#spanner-hints)
and the [pre-existing ordering residual](site/docs/limitations.html#spanner-ordering).

Native Spanner `Read` and `StreamingRead` support secondary indexes, including
the Go SDK's `ReadUsingIndex` and `ReadRowUsingIndex`, when the trusted snapshot
resolves exactly one ordinary `INDEX` and every effective ordering key is Show
in the effective policy without JSON path filtering. The declared index keys plus any missing base-table
primary-key columns must all resolve; missing key/primary-key metadata refuses.
Plain index equality, prefixes, ranges and all-keys reads pass through unchanged.
Spanner still enforces its index coverage and normal Read key/column requirements.
Blind and masked output columns still use normal tokenization and masking,
including SQL NULL for unsupported unlisted types in Tokenize policies.
Protected native index equality has one narrow exception: one exact declared
key of an ordinary, unmanaged `INDEX` whose trusted catalog proves `IS_UNIQUE`
and `INDEX_STATE = READ_WRITE`. Declared components must be non-generated scalar
text, with at least one blind component supplied as a valid token in that column's
domain and current access context; other components and missing implicit PK
suffixes must be Show. No effective key may have JSON path filtering. Nullable
columns are supported with non-NULL values, including `UNIQUE NULL_FILTERED`
indexes; every NULL component is conservatively refused. The supplied key must
contain exactly the declared columns, in catalog order, without an implicit PK
suffix. Multiple keys, prefixes, ranges, all-keys and unsupported shapes refuse
NY004 whenever any effective key is protected. This guarantees at most one row;
`limit = 1` never substitutes for uniqueness. Input decryption, token permissions
and output conversion use the existing pipeline. SQL `FORCE_INDEX` rules stay
unchanged. Unknown, ambiguous,
search, vector and other non-ordinary indexes also refuse before forwarding.
Admission, session ownership, transactions, partition/data-boost refusals and
result-release fences use the existing read path. Audit labels remain
`Read table=... columns=...` (neither index names nor key values); allowed records
count released rows/tokens and preflight refusals release zero. Run benign SDK
acceptance from this crate with Docker, Go, Bash, Python and curl available:

```bash
NUNYA_D2_WORK=/your/task/output NUNYA_D2_CONTAINER=your-unique-name \
NUNYA_D2_NUNYA=/path/to/nunya bash harness/spanner/d2.sh index index-equality
```

See [the equality reproduction notes](harness/spanner/INDEX-EQUALITY.md) for exact SDK/emulator coverage and limits.

Outputs live under that work folder and the harness deletes its own emulator on exit.

Catalog discovery defaults to off on every route. Set top-level
`schema_discovery = true` and restart for the fixed names/structure subset.
Object names visible to the upstream identity are not hidden by column policy.
PostgreSQL, Spanner PostgreSQL and native GoogleSQL have deliberately limited
query grammars; see [supported queries and migration](docs/schema-discovery.md).

Protected variable-length text uses authenticated v2 padding with a default 32-byte
minimum power-of-two payload bucket and a 254 UTF-8 byte input cap. Per-domain
`text_padding = { mode = "fixed", bytes = 254 }` hides length within that capacity;
`{ mode = "none" }` exposes exact length. See the [policy reference](site/docs/policy.html#text-padding)
for configurable bucket minima, refusals and reload behavior. Equality and frequency
remain visible. Previously issued v1 tokens still decode; upgrading or changing
padding can change new deterministic token spellings, so refresh token-string caches.
Temporal tokens retain their existing representation.
