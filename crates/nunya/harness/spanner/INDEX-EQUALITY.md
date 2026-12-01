# Native unique-index token equality

From `crates/nunya`, with Docker, Go, Bash, Python, curl and a built `nunya`:

```bash
NUNYA_D2_WORK=/your/task/output NUNYA_D2_CONTAINER=your-unique-name \
NUNYA_D2_NUNYA=/path/to/nunya bash harness/spanner/d2.sh index index-equality
```

Use a fresh output directory outside the checkout. The harness sets Go caches
and TEMP/TMP there, starts emulator 1.5.41, checks the policy, serves the gateway,
creates a principal, grants the native route, and acquires normal access contexts.
It removes its own emulator and gateway on exit. SDK dependencies pin Spanner
v1.87.0; Go 1.24.5 was used for the initial acceptance.

`index` preserves plain-index prefix/range/all-key coverage. `index-equality`
acquires a separate source context and reads a blind token there, then acquires
the target context, reads its own token by base-table PK and uses it through
`ReadRowUsingIndex`, `ReadUsingIndex` and unary `Read`. The fixtures include an
ordinary UNIQUE index, UNIQUE NULL_FILTERED, and a two-column UNIQUE
NULL_FILTERED index `(Country, Email)`, with nullable declared columns and a
shown implicit `Id` suffix. Returned Email must equal the target context's token;
Phone must remain masked. Counts and verdicts are printed, never values or tokens.

The target context performs seven allowed reads and releases six rows and six token records, including an empty exact composite lookup. Eleven refused
requests release zero: nonunique index, appended implicit PK, composite prefix,
multiple keys, all keys, range, nullable NULL, filtered NULL, composite NULL,
foreign-context token and plaintext in a blind component. The audit check also
requires value-free `Read table=Customers columns=Email,Phone` labels.

Only one exact declared key, in catalog order, is supported when any effective
key is protected. Trusted metadata must prove ordinary INDEX, unique,
READ_WRITE, unmanaged and complete key ordinals. Each declared component must
be non-generated scalar text, either Show or blind with a valid token for that
column's domain and access context; at least one must be blind. Every implicit
PK suffix must be Show. JSON path filtering, masked keys, unknown/ambiguous
metadata and unsupported types refuse. A NULL component always refuses,
including on a non-filtered UNIQUE index. Implicit PK values are never appended
to the request. No SQL FORCE_INDEX or scan exception is introduced.

The initial direct SDK/emulator contract probe confirmed declared arity 1/2,
rejected implicit-suffix arity 2/3 and composite prefixes, returned one row for a
typed nullable unique key, and returned zero for a typed NULL_FILTERED key.
Duplicate non-NULL and non-filtered NULL writes failed with AlreadyExists; two NULL writes succeeded with only a UNIQUE NULL_FILTERED index.
This is local emulator evidence, not production Spanner qualification. Official
contracts: [unique indexes](https://docs.cloud.google.com/spanner/docs/secondary-indexes#unique-indexes),
[catalog fields](https://docs.cloud.google.com/spanner/docs/information-schema#indexes).
