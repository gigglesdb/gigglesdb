# Names-only schema discovery

Catalog discovery is disabled by default on PostgreSQL, Spanner PostgreSQL
(PGAdapter), and native Spanner GoogleSQL routes. To enable the closed subset,
set this top-level service setting before any TOML section and restart Nunya:

```toml
schema_discovery = true
```

The setting applies to every public query path, including PostgreSQL simple
queries and extended Parse/Describe/Bind/Execute, and native unary and streaming
Spanner SQL. It is restart-only: config reload reports the change but retains
the running setting. Internal trusted snapshot capture remains available with
discovery disabled. Discovery does not change user-table column policy.

Enabling it reveals approved object names and structural metadata visible to
the gateway's upstream identity, including objects outside the policy snapshot
and selected schemas. It does not filter names according to column treatment.

## Query subset

For PostgreSQL discovery, use lowercase unquoted column/alias spellings or
exact quoted spelling; uppercase unquoted columns/aliases currently refuse.
Unqualified pg_* relation names are reserved and refused.

Use one fully qualified allowlisted catalog relation, explicit bare column
projections (optionally aliased), an optional table alias, bare-column ORDER BY,
and nonnegative integer LIMIT/OFFSET. For example:

```sql
SELECT table_name, table_type FROM information_schema.tables;
SELECT column_name, data_type FROM information_schema.columns;
SELECT relname, relkind FROM pg_catalog.pg_class;
```

The general PostgreSQL discovery grammar rejects WHERE and joins to avoid
forwarding client-chosen operators through PostgreSQL's user-defined operator
resolution. The fixed psql shapes below are a separate local response path. GoogleSQL
also permits comparisons (=, <>, <, <=, >, >=), AND/OR, IS NULL/IS NOT NULL,
parentheses, literals and named parameters against allowlisted columns:

```sql
SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA=@schema ORDER BY TABLE_NAME LIMIT 20;
```

The general query grammars reject wildcard projections, functions, casts, computed outputs,
aggregates, grouping, DISTINCT, joins, CTEs, subqueries, set operations, locking,
writes, mixed catalog/user reads, and multiple statements containing a catalog
read. Unknown relations or columns fail closed wherever referenced. Relation
qualification is required; PostgreSQL quoted names containing a dot are not
catalog qualification. The existing table-free driver probes
current_schema(), current_database(), current_catalog and supported session
settings remain separate from this setting.

## Metadata allowlist

PostgreSQL supports structural columns of information_schema.schemata, tables,
columns, table_constraints, key_column_usage, referential_constraints,
constraint_column_usage and constraint_table_usage. PostgreSQL additionally
supports pg_catalog.pg_namespace, pg_class, pg_attribute, pg_type,
pg_constraint and pg_index. Spanner PostgreSQL permits only the listed
information_schema subset. The exact fixed columns and their types are listed
in src/dialect/discovery.rs; upstream additions never become available
implicitly.

GoogleSQL supports the fixed INFORMATION_SCHEMA subset SCHEMATA, TABLES,
COLUMNS, INDEXES, INDEX_COLUMNS, TABLE_CONSTRAINTS, KEY_COLUMN_USAGE,
REFERENTIAL_CONSTRAINTS, CONSTRAINT_TABLE_USAGE, CONSTRAINT_COLUMN_USAGE,
VIEWS, SEQUENCES, CHANGE_STREAMS, CHANGE_STREAM_TABLES and
CHANGE_STREAM_COLUMNS. Exact columns are in src/dialect/googlesql/catalog.rs.

No route exposes column defaults, generated/check/index expressions, view or
routine definitions, statistics, query or session activity, roles, ACLs,
comments, storage sizes or user row values through discovery.

## Spanner migration and client limits

Earlier native GoogleSQL behavior allowed catalog discovery unconditionally.
Upgrading disables it unless schema_discovery=true is configured and the
service restarted. The setting restores the listed names/structure subset;
SPANNER_STATISTICS is removed, and previously accepted catalog joins, CTEs,
UNION and COUNT(*) are now refused. This intentionally narrows discovery to
auditable metadata reads with no expression or nested-query bypass.

Direct SQL clients can run the examples above. The bounded psql operations
below are also supported. This is not complete psql, JDBC getMetaData, ORM
reflection, or migration-tool compatibility. Other workflows commonly request
functions, catalog joins, predicates, defaults or expression text and can
receive a refusal even when discovery is enabled. No automatic fallback or
broader metadata access is provided.

## Stock psql scope

With `schema_discovery=true`, stock psql 16.15 connected to PostgreSQL 18.6 can
run the common `\d` relation list and `\d public.discovery_child` ordinary-table
describe flow (also `\d discovery_child` using the pinned search path). Only the captured fixed SQL shapes in
`src/dialect/pg/psql_templates.rs` match; whitespace/comments and one trailing
semicolon are immaterial. Named lookup currently accepts schema-qualified or unqualified,
ASCII simple identifier names through psql's anchored literal-name patterns.
Arbitrary regex patterns, modified projections/functions, other psql versions
or describe variants, mixed statements and unknown OIDs fail closed. A missing
ordinary table produces psql's normal missing-relation diagnostic.

These queries never reach upstream. The gateway synthesizes results solely
from its trusted policy snapshot, so this psql path is limited to captured
schemas and snapshot age. The list follows the session's pinned search path
and shows table, view, materialized-view and foreign-table names. Describe is
limited to ordinary tables with captured PostgreSQL column identities; tables
without such identities (including zero-column tables) are omitted from named
lookup. Views, sequences, partition/inheritance details and other object kinds
are not supported describe targets.

Columns show stored names, mapped types and nullability. Type precision and
other modifiers are shown only where retained in `ColumnType`; this is not an
exact `format_type` replacement. PK/unique key and unique-index names and exact
column memberships come from constraint coverage. Display text such as
`columns ("id") [definition omitted]` is locally constructed; inexact key
expressions show only `[definition omitted]`. Ordinary nonunique indexes are
not captured by this snapshot and are omitted. Paired exact foreign-key
coverage supplies locally constructed `FOREIGN KEY (...) REFERENCES ... (...)`
text; actions/deferrability and other unavailable details are omitted.

Owner displays `[omitted]`. Defaults, generated expressions, collation,
identity-generation details, definitions, comments, statistics, roles, ACLs,
RLS policies, triggers/rules, publications, storage and inheritance details are
omitted or returned as empty local results. Internal describe control flags are
neutral placeholders used to skip omitted sections, not assertions that those
features are absent upstream. This display is deliberately incomplete and is
not a migration schema export. Snapshot default/generated/view text is never
read by the local result builder. Synthetic response fields use PostgreSQL text
types in both text and binary formats.

Both simple and extended protocols share the opt-in switch and normal
admission, snapshot freshness, transaction and readlog checks. Prepared local
portals honor row limits/exhaustion and refuse if their structural result has
changed since Parse. Queued discovery rows recheck authority, policy and freshness
when emitted; a failed deferred extended release closes the connection. Pipelined
discovery that would append another local result after earlier data rows in the
same socket batch is conservatively refused, preserving
the fence protecting those earlier rows. Sequential stock psql is unaffected. The switch
remains default-off and restart-only; it does
not enable this path on Spanner PostgreSQL.

## Other tested client operations and limits

Earlier broad discovery qualification tested PostgreSQL 18.6 with discovery
both disabled and enabled. These workflows remain outside the supported
subset:

| Client | Tested operation and observed limit |
| --- | --- |
| Prisma 6.19 | `db pull --print` refused `SELECT version()`. |
| Django 6.1.3 | `inspectdb` for two tables refused its first CASE/comment/catalog-join query. Its direct reflection flow also reads table rows. |
| SQLAlchemy 2.1.9 | `inspect` operations `get_table_names`, `get_columns`, `get_pk_constraint`, `get_foreign_keys`, and `get_indexes` refused dialect initialization at `SELECT pg_catalog.version()`. |
| Hibernate 6.6.16 with PostgreSQL JDBC 42.7.7 | Dialect detection and JDBC `getTables`, `getColumns`, `getPrimaryKeys`, `getImportedKeys`, and `getIndexInfo` were refused. |

Earlier direct structural SQL probes across simple and extended PostgreSQL
protocols succeeded 12/12 with discovery enabled. With discovery disabled,
44/44 catalog probes were refused; enabled mode refused 32/32 forbidden or
unsupported probes. No synthetic user-data sentinel was returned. These
results cover the general bounded grammar, not full ORM or migration support.
