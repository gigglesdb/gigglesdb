//! Constraint guess oracles: every write route refuses a chosen value that a
//! constraint would compare with stored protected values, before upstream.
use super::{RewritePlan, check::check};
use crate::{
    dialect::{Lowering, googlesql::lower_gsql, pg::PgLowering, spanner_struct::lower_mutation},
    error::{NyCode, Refusal},
    policy::{DomainName, Policy, ReadLogSink, Treatment},
    schema::{
        Column, ColumnRef, ConstraintCoverage, ConstraintKind, DependentKind, DependentObject,
        Relation, RelationKind, Snapshot, generated_name,
    },
    value::ColumnType,
};
use googleapis_tonic_google_spanner_v1::google::spanner::v1::{Mutation, mutation};
use prost_types::{ListValue, Value, value::Kind};
use std::collections::BTreeMap;

const TABLES: &[(&str, &[(&str, &str)])] = &[
    ("api_keys", &[("id", "show"), ("secret", "masked"), ("owner", "show"), ("note", "show")]),
    ("vault", &[("code", "masked"), ("body", "show")]),
    ("coupons", &[("id", "show"), ("code", "codes"), ("amount", "show"), ("hint", "codes")]),
    ("owners", &[("name", "show")]),
    (
        "redemptions",
        &[
            ("id", "show"),
            ("key_secret", "show"),
            ("vault_code", "codes"),
            ("coupon_code", "codes"),
            ("owner_tok", "codes"),
        ],
    ),
    ("bookings", &[("room", "show"), ("holder", "masked")]),
    ("notes", &[("id", "show"), ("body", "show")]),
    ("teams", &[("id", "show")]),
    ("groups", &[("id", "show")]),
    ("members", &[("id", "show"), ("team_id", "show"), ("group_secret", "masked")]),
    ("promos", &[("id", "show"), ("code", "masked"), ("alias", "masked"), ("label", "show")]),
    // Keys mixing plain and blind columns (domain "people").
    ("accounts", &[("id", "show"), ("email", "people")]),
    ("memberships", &[("account_id", "show"), ("email", "people"), ("role", "show")]),
    ("invites", &[("id", "show"), ("account_id", "show"), ("email", "people"), ("note", "show")]),
    ("seats", &[("account_id", "show"), ("email", "people")]),
    ("transfers", &[("id", "show"), ("account_ref", "show"), ("holder", "people")]),
    ("rewards", &[("id", "show"), ("account_id", "show"), ("code", "codes"), ("email", "people")]),
    ("badges", &[("id", "show"), ("account_id", "show"), ("email", "people"), ("pin", "masked")]),
    ("handles", &[("id", "show"), ("tenant", "show"), ("email", "people")]),
];
/// Generated columns (table, column, columns read), with no policy rule of
/// their own: promos.code_lower and promos.label_lower carry unique
/// constraints, promos.alias_upper none.
const GENERATED: &[(&str, &str, &[&str])] = &[
    ("promos", "code_lower", &["code"]),
    ("promos", "alias_upper", &["alias"]),
    ("promos", "label_lower", &["label"]),
    ("handles", "handle", &["tenant", "email"]),
];

fn fixture(schema: &str) -> (Snapshot, Policy) {
    fixture_with(schema, false)
}
/// The fixture with every primary key and unique constraint treating NULLs
/// as equal (Spanner without NULL_FILTERED, PostgreSQL NULLS NOT DISTINCT).
fn fixture_with(schema: &str, nulls_equal: bool) -> (Snapshot, Policy) {
    let mut policy = Policy {
        retired_domains: Default::default(),
        json_filters: Default::default(),
        allow_masked_key_writes: Default::default(),
        columns: BTreeMap::new(),
        domains: BTreeMap::new(),
        snapshot_max_age_ms: 0,
        readlog: ReadLogSink::Stdout,
    };
    let reference = |table: &str, column: &str| ColumnRef {
        schema: schema.into(),
        table: table.into(),
        column: column.into(),
    };
    let mut relations = vec![];
    for (table, columns) in TABLES {
        for (column, treatment) in *columns {
            policy.columns.insert(
                reference(table, column),
                match *treatment {
                    "show" => Treatment::Show,
                    "masked" => Treatment::Masked { placeholder: None },
                    domain => Treatment::Blind {
                        domain: DomainName(domain.into()),
                    },
                },
            );
        }
        relations.push(Relation {
            schema: schema.into(),
            name: (*table).into(),
            kind: RelationKind::Table,
            columns: columns
                .iter()
                .map(|(name, _)| Column {
                    name: (*name).into(),
                    ty: if matches!(*name, "id" | "amount" | "room") {
                        ColumnType::Int8
                    } else {
                        ColumnType::Text
                    },
                    nullable: true,
                    generated: None,
                    default: None,
                })
                .collect(),
            view_definition: None,
            primary_key: vec![],
        });
    }
    let mut dependents = vec![];
    for (table, column, reads) in GENERATED {
        let relation = relations.iter_mut().find(|r| r.name == *table).expect("table");
        relation.columns.push(Column {
            name: (*column).into(),
            ty: ColumnType::Text,
            nullable: true,
            generated: Some(format!("LOWER({})", reads.join(", "))),
            default: None,
        });
        dependents.push(DependentObject {
            kind: DependentKind::GeneratedColumn,
            name: generated_name(schema, table, column),
            reads: reads.iter().map(|c| reference(table, c)).collect(),
            writes_table: None,
        });
    }
    let constraint = |table: &str, kind, name: &str, columns: &[&str], other: &[(&str, &str)]| {
        ConstraintCoverage {
            schema: schema.into(),
            table: table.into(),
            kind,
            name: name.into(),
            columns: columns.iter().map(|c| (*c).to_owned()).collect(),
            other: other.iter().map(|(t, c)| reference(t, c)).collect(),
            inexact: false,
            nulls_equal: nulls_equal && matches!(kind, ConstraintKind::PrimaryKey | ConstraintKind::Unique),
            paired: kind.is_foreign_key(),
        }
    };
    use ConstraintKind::*;
    let mut constraints = vec![
        constraint("api_keys", PrimaryKey, "api_keys_pkey", &["id"], &[]),
        constraint("api_keys", Unique, "api_keys_secret_key", &["secret"], &[]),
        constraint("api_keys", Unique, "api_keys_secret_owner_key", &["secret", "owner"], &[]),
        constraint("vault", PrimaryKey, "vault_pkey", &["code"], &[]),
        constraint("coupons", PrimaryKey, "coupons_pkey", &["id"], &[]),
        constraint("coupons", Unique, "coupons_code_key", &["code"], &[]),
        constraint("coupons", Check, "coupons_amount_check", &["amount"], &[]),
        constraint("coupons", Check, "coupons_hint_check", &["hint"], &[]),
        constraint("owners", PrimaryKey, "owners_pkey", &["name"], &[]),
        constraint("redemptions", PrimaryKey, "redemptions_pkey", &["id"], &[]),
        constraint("bookings", Exclusion, "bookings_excl", &["room", "holder"], &[]),
        constraint("notes", PrimaryKey, "notes_pkey", &["id"], &[]),
        constraint("teams", PrimaryKey, "teams_pkey", &["id"], &[]),
        constraint("groups", PrimaryKey, "groups_pkey", &["id"], &[]),
        constraint("members", PrimaryKey, "members_pkey", &["id"], &[]),
        constraint("promos", PrimaryKey, "promos_pkey", &["id"], &[]),
        constraint("promos", Unique, "promos_code_lower_key", &["code_lower"], &[]),
        constraint("promos", Unique, "promos_label_lower_key", &["label_lower"], &[]),
        constraint("accounts", PrimaryKey, "accounts_pkey", &["id"], &[]),
        constraint("memberships", PrimaryKey, "memberships_pkey", &["account_id", "email"], &[]),
        constraint("invites", PrimaryKey, "invites_pkey", &["id"], &[]),
        constraint("seats", PrimaryKey, "seats_pkey", &["account_id", "email"], &[]),
        constraint("transfers", PrimaryKey, "transfers_pkey", &["id"], &[]),
        constraint("rewards", PrimaryKey, "rewards_pkey", &["id"], &[]),
        constraint("rewards", Unique, "rewards_code_email_key", &["code", "email"], &[]),
        constraint("badges", PrimaryKey, "badges_pkey", &["id"], &[]),
        constraint("badges", Unique, "badges_account_email_pin_key", &["account_id", "email", "pin"], &[]),
        constraint("handles", PrimaryKey, "handles_pkey", &["id"], &[]),
        constraint("handles", Unique, "handles_handle_key", &["handle"], &[]),
    ];
    // Foreign keys with their column pairing: memberships.account_id is a
    // plain key into a table that also has a blind column; invites pairs
    // plain with plain and blind with blind in one domain; transfers pairs
    // plain with blind; rewards pairs blind columns of two domains.
    for (name, child, child_columns, parent, parent_columns) in [
        ("memberships_account_fkey", "memberships", &["account_id"][..], "accounts", &["id"][..]),
        ("invites_membership_fkey", "invites", &["account_id", "email"][..], "memberships", &["account_id", "email"][..]),
        ("transfers_seat_fkey", "transfers", &["account_ref", "holder"][..], "seats", &["email", "account_id"][..]),
        ("rewards_seat_fkey", "rewards", &["account_id", "code"][..], "seats", &["account_id", "email"][..]),
    ] {
        let refs = |table: &'static str, columns: &[&'static str]| -> Vec<(&'static str, &'static str)> {
            columns.iter().map(|c| (table, *c)).collect()
        };
        constraints.push(constraint(child, FkReferencing, name, child_columns, &refs(parent, parent_columns)));
        constraints.push(constraint(parent, FkReferenced, name, parent_columns, &refs(child, child_columns)));
    }
    for (name, child, parent, column) in [
        ("redemptions_key_fkey", "key_secret", "api_keys", "secret"),
        ("redemptions_vault_fkey", "vault_code", "vault", "code"),
        ("redemptions_coupon_fkey", "coupon_code", "coupons", "code"),
        ("redemptions_owner_fkey", "owner_tok", "owners", "name"),
        ("members_team_fkey", "team_id", "teams", "id"),
        ("members_group_fkey", "group_secret", "groups", "id"),
    ] {
        let table = if name.starts_with("members") { "members" } else { "redemptions" };
        constraints.push(constraint(table, FkReferencing, name, &[child], &[(parent, column)]));
        constraints.push(constraint(parent, FkReferenced, name, &[column], &[(table, child)]));
    }
    for relation in &mut relations {
        relation.primary_key = constraints
            .iter()
            .filter(|c| c.kind == PrimaryKey && c.table == relation.name)
            .flat_map(|c| c.columns.clone())
            .collect();
    }
    let snapshot = Snapshot::new(relations, dependents, vec![schema.into()], 0).with_constraints(constraints);
    let policy = crate::policy::effective::legacy_policy(policy, &snapshot);
    (snapshot, policy)
}

fn pg(sql: &str) -> Result<RewritePlan, Refusal> {
    pg_with(false, sql)
}
fn pg_with(nulls_equal: bool, sql: &str) -> Result<RewritePlan, Refusal> {
    let (snapshot, policy) = fixture_with("public", nulls_equal);
    let statements = PgLowering.lower(sql, &snapshot, &policy, &[])?;
    assert_eq!(statements.len(), 1, "{sql}");
    check(&statements[0], &policy, &snapshot)
}
fn gsql(sql: &str) -> Result<RewritePlan, Refusal> {
    gsql_with(false, sql)
}
fn gsql_with(nulls_equal: bool, sql: &str) -> Result<RewritePlan, Refusal> {
    let (snapshot, policy) = fixture_with("", nulls_equal);
    let (statement, _) = lower_gsql(sql, &snapshot, &policy)?;
    check(&statement, &policy, &snapshot)
}
fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::StringValue(value.into())),
    }
}
fn null() -> Value {
    Value {
        kind: Some(Kind::NullValue(0)),
    }
}
fn write(table: &str, columns: &[&str], values: Vec<Value>) -> mutation::Write {
    mutation::Write {
        table: table.into(),
        columns: columns.iter().map(|c| (*c).to_owned()).collect(),
        values: vec![ListValue { values }],
    }
}
fn mutate(operation: mutation::Operation) -> Result<RewritePlan, Refusal> {
    mutate_with(false, operation)
}
fn mutate_with(nulls_equal: bool, operation: mutation::Operation) -> Result<RewritePlan, Refusal> {
    let (snapshot, policy) = fixture_with("", nulls_equal);
    let lowered = lower_mutation(
        &Mutation {
            operation: Some(operation),
        },
        &snapshot,
        &policy,
    )?;
    check(&lowered.stmt, &policy, &snapshot)
}
fn refused(result: Result<RewritePlan, Refusal>, code: NyCode, what: &str) -> Refusal {
    let error = result.expect_err(what);
    assert_eq!(error.code, code, "{what}: {}", error.message());
    error
}

#[test]
fn postgres_routes_refuse_chosen_values_into_masked_constraints() {
    let masked = [
        // Masked unique column: simple and extended protocol, ON CONFLICT, SELECT source.
        "INSERT INTO api_keys (id, secret) VALUES (1, 'guess')",
        "INSERT INTO api_keys (id, secret) VALUES ($1, $2)",
        "INSERT INTO api_keys (id, secret) VALUES (1, 'guess') ON CONFLICT DO NOTHING",
        "INSERT INTO api_keys (id, secret) VALUES (1, $1) RETURNING id",
        "INSERT INTO api_keys (id, secret) SELECT id, body FROM notes",
        "INSERT INTO api_keys (id, secret) VALUES (1, lower($1))",
        "UPDATE api_keys SET secret = $1 WHERE id = 1",
        "INSERT INTO api_keys (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET secret = 'guess'",
        // Masked primary key.
        "INSERT INTO vault (code, body) VALUES ($1, 'x')",
        "UPDATE vault SET code = 'guess' WHERE body = 'x'",
        // Composite (masked, plain) unique: updating only the plain part.
        "UPDATE api_keys SET owner = 'x' WHERE id = 1",
        "INSERT INTO api_keys (id, owner) VALUES (1, 'x')",
        // Plain and blind children referencing masked parents.
        "INSERT INTO redemptions (id, key_secret) VALUES (1, $1)",
        "INSERT INTO redemptions (id, vault_code) VALUES (1, $1)",
        // Exclusion constraint over a masked column.
        "INSERT INTO bookings (room) VALUES (1)",
    ];
    for sql in masked {
        refused(pg(sql), NyCode::MaskedExpression, sql);
    }
    let blind = [
        // Blind child referencing a plain parent.
        "INSERT INTO redemptions (id, owner_tok) VALUES (1, $1)",
        // A check constraint over a blind column.
        "INSERT INTO coupons (id, hint) VALUES (1, $1)",
        "UPDATE coupons SET hint = 'tok' WHERE id = 1",
        // Changing a plain parent key referenced by a blind child reveals
        // whether a child token's plaintext equals the old key.
        "UPDATE owners SET name = 'x' WHERE name = 'y'",
        "INSERT INTO owners (name) VALUES ('x') ON CONFLICT (name) DO UPDATE SET name = 'y'",
    ];
    for sql in blind {
        refused(pg(sql), NyCode::TokenOutsideDomain, sql);
    }
    let error = refused(
        pg("INSERT INTO api_keys (id, secret) VALUES (1, $1)"),
        NyCode::MaskedExpression,
        "message",
    );
    assert_eq!(
        error.message(),
        "column api_keys.secret is covered by unique constraint api_keys_secret_key over masked column api_keys.secret; a chosen value would confirm guesses of stored values"
    );
    assert_eq!(
        refused(pg("UPDATE api_keys SET owner = $1 WHERE id = 1"), NyCode::MaskedExpression, "composite").message(),
        "column api_keys.owner is covered by unique constraint api_keys_secret_owner_key over masked column api_keys.secret; a chosen value would confirm guesses of stored values"
    );
    assert_eq!(
        refused(pg("INSERT INTO coupons (id, hint) VALUES (1, $1)"), NyCode::TokenOutsideDomain, "check").message(),
        "column coupons.hint is covered by check constraint coupons_hint_check, which is not an equality over columns of one blind domain; a written value would confirm guesses of stored values"
    );
}

#[test]
fn postgres_routes_keep_legitimate_writes() {
    for sql in [
        // Same-domain tokens into blind unique, primary-key and foreign-key columns.
        "INSERT INTO coupons (id, code) VALUES (1, $1)",
        "INSERT INTO coupons (id, code) VALUES (1, 'tok') ON CONFLICT DO NOTHING",
        "UPDATE coupons SET code = $1 WHERE id = 1",
        "INSERT INTO redemptions (id, coupon_code) VALUES (1, $1)",
        // NULL, DEFAULT and omitted protected columns.
        "INSERT INTO api_keys (id, secret, note) VALUES (1, NULL, 'x')",
        "INSERT INTO api_keys (id, secret) VALUES (1, DEFAULT)",
        "UPDATE members SET group_secret = NULL WHERE id = 1",
        "INSERT INTO vault (body) VALUES ('x')",
        "INSERT INTO redemptions (id, key_secret, owner_tok) VALUES (1, NULL, NULL)",
        // Plain columns whose constraints involve no protected column.
        "INSERT INTO api_keys (id, note) VALUES (1, 'x')",
        "UPDATE api_keys SET note = $1 WHERE id = 1",
        "INSERT INTO coupons (id, amount) VALUES (1, 5)",
        // A new parent row is never checked against its children.
        "INSERT INTO owners (name) VALUES ($1)",
        "INSERT INTO api_keys (id, note) VALUES (1, 'x') ON CONFLICT DO NOTHING",
        "INSERT INTO notes (id, body) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET body = 'x'",
    ] {
        pg(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
    }
}

#[test]
fn googlesql_dml_refuses_guesses_and_keeps_legitimate_writes() {
    for sql in [
        "INSERT INTO api_keys (id, secret) VALUES (1, @secret)",
        "INSERT INTO api_keys (id, secret) VALUES (1, @secret) THEN RETURN id",
        "INSERT INTO api_keys (id, secret) VALUES (1, 'guess')",
        "UPDATE api_keys SET secret = @secret WHERE id = 1",
        "UPDATE api_keys SET owner = @owner WHERE id = 1 THEN RETURN id",
        "INSERT INTO vault (code, body) VALUES (@code, 'x')",
        "INSERT INTO redemptions (id, key_secret) VALUES (1, @k)",
        "INSERT INTO redemptions (id, vault_code) VALUES (1, @tok)",
    ] {
        refused(gsql(sql), NyCode::MaskedExpression, sql);
    }
    for sql in [
        "INSERT INTO redemptions (id, owner_tok) VALUES (1, @tok)",
        "INSERT INTO coupons (id, hint) VALUES (1, @tok) THEN RETURN id",
    ] {
        refused(gsql(sql), NyCode::TokenOutsideDomain, sql);
    }
    for sql in [
        "INSERT INTO coupons (id, code) VALUES (1, @tok) THEN RETURN id",
        "INSERT INTO redemptions (id, coupon_code) VALUES (1, @tok)",
        "INSERT INTO api_keys (id, secret, note) VALUES (1, NULL, 'x')",
        "INSERT INTO api_keys (id, note) VALUES (1, @note)",
        "UPDATE api_keys SET note = @note WHERE id = 1 THEN RETURN id",
        "INSERT INTO notes (id, body) VALUES (1, 'x')",
    ] {
        gsql(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
    }
}

#[test]
fn native_mutations_refuse_guesses_and_keep_legitimate_writes() {
    use mutation::Operation::{Insert, InsertOrUpdate, Replace, Update};
    let operations: [fn(mutation::Write) -> mutation::Operation; 4] =
        [Insert, Update, InsertOrUpdate, Replace];
    for operation in operations {
        // A masked unique column, a masked primary key (an Update keyed by it
        // fails exactly when the guessed row is absent) and a masked parent.
        refused(
            mutate(operation(write("api_keys", &["id", "secret"], vec![text("1"), text("guess")]))),
            NyCode::MaskedExpression,
            "masked unique",
        );
        refused(
            mutate(operation(write("vault", &["code", "body"], vec![text("guess"), text("x")]))),
            NyCode::MaskedExpression,
            "masked primary key",
        );
        refused(
            mutate(operation(write("redemptions", &["id", "key_secret"], vec![text("1"), text("guess")]))),
            NyCode::MaskedExpression,
            "masked parent",
        );
        refused(
            mutate(operation(write("redemptions", &["id", "owner_tok"], vec![text("1"), text("tok")]))),
            NyCode::TokenOutsideDomain,
            "plain parent",
        );
        refused(
            mutate(operation(write("coupons", &["id", "hint"], vec![text("1"), text("tok")]))),
            NyCode::TokenOutsideDomain,
            "blind check",
        );
        let plan = mutate(operation(write("coupons", &["id", "code"], vec![text("1"), text("tok")]))).unwrap();
        assert_eq!(plan.inputs.len(), 1, "the same-domain token is decrypted");
        let nulls = mutate(operation(write("api_keys", &["id", "secret", "note"], vec![text("1"), null(), text("x")])));
        if matches!(operation(write("owners", &[], vec![])), Insert(_)) {
            nulls.unwrap();
        } else {
            // A plain child references the masked column: changing it (even
            // to NULL) or replacing the row confirms whether it is referenced.
            refused(nulls, NyCode::MaskedExpression, "rekey of a referenced row");
        }
        mutate(operation(write("redemptions", &["id", "coupon_code"], vec![text("1"), text("tok")]))).unwrap();
        mutate(operation(write("notes", &["id", "body"], vec![text("1"), text("x")]))).unwrap();
        // Key columns only identify the row for Update and InsertOrUpdate, so
        // a referenced key cannot change; Replace deletes the referenced row.
        let parent = mutate(operation(write("owners", &["name"], vec![text("x")])));
        if matches!(operation(write("owners", &[], vec![])), Replace(_)) {
            refused(parent, NyCode::TokenOutsideDomain, "parent replace");
        } else {
            parent.unwrap();
        }
    }
}

#[test]
fn unresolved_and_inexact_constraints_fail_closed() {
    let (snapshot, policy) = fixture("public");
    let mut constraints = snapshot.constraints.clone();
    constraints.push(ConstraintCoverage {
        schema: "public".into(),
        table: "notes".into(),
        kind: ConstraintKind::FkReferencing,
        name: "notes_unknown_fkey".into(),
        columns: vec!["body".into()],
        other: vec![],
        inexact: true,
        nulls_equal: false,
        paired: false,
    });
    constraints.push(ConstraintCoverage {
        schema: "public".into(),
        table: "coupons".into(),
        kind: ConstraintKind::Unique,
        name: "coupons_lower_code".into(),
        columns: vec!["code".into()],
        other: vec![],
        inexact: true,
        nulls_equal: false,
        paired: false,
    });
    let snapshot = snapshot.with_constraints(constraints);
    let run = |sql: &str| {
        let statements = PgLowering.lower(sql, &snapshot, &policy, &[]).unwrap();
        check(&statements[0], &policy, &snapshot)
    };
    assert_eq!(
        refused(run("UPDATE notes SET body = 'x' WHERE id = 1"), NyCode::MaskedExpression, "unknown parent").message(),
        "column notes.body is covered by foreign key constraint notes_unknown_fkey whose referenced columns are unknown; a chosen value would confirm guesses of stored values"
    );
    refused(run("INSERT INTO coupons (id, code) VALUES (1, $1)"), NyCode::TokenOutsideDomain, "expression index");
    run("UPDATE notes SET body = NULL WHERE id = 1").unwrap();
}

#[test]
fn parent_deletes_and_rekeys_refused_when_a_protected_side_references_them() {
    let masked = [
        // Masked child: simple and extended protocol, USING and RETURNING.
        "DELETE FROM groups WHERE id = 1",
        "DELETE FROM groups WHERE id = $1",
        "DELETE FROM groups USING teams WHERE groups.id = teams.id RETURNING groups.id",
        // Masked parent column referenced by a blind or a plain child.
        "DELETE FROM vault WHERE body = 'x'",
        "DELETE FROM api_keys WHERE id = 1",
        // Rekeying a referenced row, whatever the new value.
        "UPDATE groups SET id = 2 WHERE id = 1",
        "UPDATE groups SET id = NULL WHERE id = 1",
        "UPDATE api_keys SET secret = NULL WHERE id = 1",
        "INSERT INTO groups (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 2",
    ];
    for sql in masked {
        refused(pg(sql), NyCode::MaskedExpression, sql);
    }
    assert_eq!(
        refused(pg("DELETE FROM groups WHERE id = 1"), NyCode::MaskedExpression, "message").message(),
        "table groups is referenced by foreign key constraint members_group_fkey over masked column members.group_secret; deleting or rekeying a referenced row would confirm guesses of stored values"
    );
    // A blind child referencing a plain parent.
    for sql in ["DELETE FROM owners WHERE name = 'x'", "UPDATE owners SET name = NULL WHERE name = 'x'"] {
        refused(pg(sql), NyCode::TokenOutsideDomain, sql);
    }
    assert_eq!(
        refused(pg("DELETE FROM owners WHERE name = $1"), NyCode::TokenOutsideDomain, "message").message(),
        "table owners is referenced by foreign key constraint redemptions_owner_fkey, which is not an equality over columns of one blind domain; deleting or rekeying a referenced row would confirm guesses of stored values"
    );
    refused(pg("TRUNCATE groups"), NyCode::StatementNotAllowed, "truncate");
    refused(pg("TRUNCATE teams"), NyCode::StatementNotAllowed, "truncate");
    for sql in [
        // Plain child of a plain parent, same-domain blind child of a blind parent.
        "DELETE FROM teams WHERE id = 1",
        "DELETE FROM teams WHERE id = $1 RETURNING id",
        "UPDATE teams SET id = 2 WHERE id = 1",
        "DELETE FROM coupons WHERE id = 1",
        "DELETE FROM coupons USING notes WHERE coupons.id = notes.id",
        // Children and unreferenced tables.
        "DELETE FROM members WHERE id = 1",
        "DELETE FROM notes WHERE id = 1",
    ] {
        pg(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
    }
}

#[test]
fn googlesql_parent_deletes_refused_when_a_protected_child_references_them() {
    for sql in [
        "DELETE FROM groups WHERE id = 1",
        "DELETE FROM groups WHERE id = @id THEN RETURN id",
        "DELETE groups WHERE id = @id",
        "DELETE FROM vault WHERE body = 'x'",
        "UPDATE groups SET id = NULL WHERE id = 1",
    ] {
        refused(gsql(sql), NyCode::MaskedExpression, sql);
    }
    refused(
        gsql("DELETE FROM owners WHERE name = @n THEN RETURN name"),
        NyCode::TokenOutsideDomain,
        "blind child",
    );
    refused(gsql("TRUNCATE TABLE groups"), NyCode::StatementNotAllowed, "truncate");
    for sql in [
        "DELETE FROM teams WHERE id = @id THEN RETURN id",
        "DELETE FROM coupons WHERE id = 1",
        "DELETE FROM members WHERE id = 1",
    ] {
        gsql(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
    }
}

#[test]
fn delete_and_replace_mutations_refused_when_a_protected_child_references_them() {
    use googleapis_tonic_google_spanner_v1::google::spanner::v1::{KeyRange, KeySet, key_range};
    use mutation::Operation::{Delete, InsertOrUpdate, Replace, Update};
    let delete = |table: &str, key_set: KeySet| {
        mutate(Delete(mutation::Delete {
            table: table.into(),
            key_set: Some(key_set),
        }))
    };
    let keys = KeySet {
        keys: vec![ListValue { values: vec![text("1")] }],
        ..Default::default()
    };
    let range = KeySet {
        ranges: vec![KeyRange {
            start_key_type: Some(key_range::StartKeyType::StartClosed(ListValue {
                values: vec![text("1")],
            })),
            end_key_type: Some(key_range::EndKeyType::EndOpen(ListValue {
                values: vec![text("9")],
            })),
        }],
        ..Default::default()
    };
    let all = KeySet {
        all: true,
        ..Default::default()
    };
    for key_set in [keys, range, all] {
        refused(delete("groups", key_set.clone()), NyCode::MaskedExpression, "masked child");
        refused(delete("owners", key_set.clone()), NyCode::TokenOutsideDomain, "blind child");
        delete("teams", key_set.clone()).unwrap();
        delete("members", key_set).unwrap();
    }
    refused(
        mutate(Replace(write("groups", &["id"], vec![text("1")]))),
        NyCode::MaskedExpression,
        "replace",
    );
    mutate(Replace(write("teams", &["id"], vec![text("1")]))).unwrap();
    // Update and InsertOrUpdate cannot change a key, so writing a referenced
    // parent's key columns is allowed.
    mutate(Update(write("groups", &["id"], vec![text("1")]))).unwrap();
    mutate(InsertOrUpdate(write("groups", &["id"], vec![text("1")]))).unwrap();
}

const NULL_EQUAL: &str = "column api_keys.secret is covered by unique constraint api_keys_secret_key over masked column api_keys.secret, which treats NULLs as equal; a NULL, DEFAULT or omitted value would confirm guesses of stored values";

#[test]
fn postgres_null_writes_refused_only_under_null_equal_unique() {
    let null_writes = [
        // NULL, DEFAULT and omitted values for a masked unique column.
        "INSERT INTO api_keys (id, secret, note) VALUES (1, NULL, 'x')",
        "INSERT INTO api_keys (id, secret) VALUES (1, DEFAULT)",
        "INSERT INTO api_keys (id, secret) VALUES ($1, NULL)",
        "INSERT INTO api_keys (id, note) VALUES (1, 'x')",
        "INSERT INTO api_keys (id, note) VALUES ($1, $2) RETURNING id",
        "INSERT INTO api_keys (id, note) VALUES (1, 'x') ON CONFLICT DO NOTHING",
        "INSERT INTO api_keys (id, note) SELECT id, body FROM notes",
        // The plain part of a NULL-equal (masked, plain) unique constraint.
        "UPDATE api_keys SET owner = NULL WHERE id = 1",
        // A masked key column left out.
        "INSERT INTO vault (body) VALUES ('x')",
    ];
    for sql in null_writes {
        pg(sql).unwrap_or_else(|e| panic!("NULLS DISTINCT {sql}: {:?} {}", e.code, e.message()));
        refused(pg_with(true, sql), NyCode::MaskedExpression, sql);
    }
    assert_eq!(
        refused(pg_with(true, "INSERT INTO api_keys (id, note) VALUES (1, 'x')"), NyCode::MaskedExpression, "omitted").message(),
        NULL_EQUAL
    );
    // Changing the stored secret, which a plain child references, is refused
    // either way; under a NULL-equal unique constraint the NULL itself is.
    for sql in [
        "UPDATE api_keys SET secret = NULL WHERE id = 1",
        "UPDATE api_keys SET secret = DEFAULT WHERE id = 1 RETURNING id",
        "INSERT INTO api_keys (id, secret) VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET secret = NULL",
    ] {
        assert!(refused(pg(sql), NyCode::MaskedExpression, sql).message().contains("referenced by foreign key"), "{sql}");
        assert_eq!(refused(pg_with(true, sql), NyCode::MaskedExpression, sql).message(), NULL_EQUAL, "{sql}");
    }
    // NULL-equal constraints over no masked column keep the exemption.
    for sql in [
        "INSERT INTO notes (id, body) VALUES (1, NULL)",
        "INSERT INTO notes (id, body) VALUES (1, 'x') ON CONFLICT DO NOTHING",
        "UPDATE members SET group_secret = NULL WHERE id = 1",
        "INSERT INTO redemptions (id, key_secret) VALUES (1, NULL)",
        "UPDATE api_keys SET note = NULL WHERE id = 1",
    ] {
        pg_with(true, sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
    }
}

#[test]
fn googlesql_null_writes_refused_only_without_null_filtered() {
    for sql in [
        "INSERT INTO api_keys (id, secret, note) VALUES (1, NULL, 'x')",
        "INSERT INTO api_keys (id, secret) VALUES (1, NULL) THEN RETURN id",
        "INSERT INTO api_keys (id, note) VALUES (1, @note)",
        "INSERT INTO api_keys (id, note) VALUES (1, 'x') THEN RETURN id",
        "UPDATE api_keys SET owner = NULL WHERE id = 1",
        "INSERT INTO vault (body) VALUES ('x')",
    ] {
        gsql(sql).unwrap_or_else(|e| panic!("NULL_FILTERED {sql}: {:?} {}", e.code, e.message()));
        refused(gsql_with(true, sql), NyCode::MaskedExpression, sql);
    }
    for sql in [
        "UPDATE api_keys SET secret = NULL WHERE id = 1",
        "UPDATE api_keys SET secret = NULL WHERE id = 1 THEN RETURN id",
    ] {
        assert!(refused(gsql(sql), NyCode::MaskedExpression, sql).message().contains("referenced by foreign key"), "{sql}");
        assert_eq!(refused(gsql_with(true, sql), NyCode::MaskedExpression, sql).message(), NULL_EQUAL, "{sql}");
    }
    assert_eq!(
        refused(gsql_with(true, "INSERT INTO api_keys (id, note) VALUES (1, @note)"), NyCode::MaskedExpression, "omitted").message(),
        NULL_EQUAL
    );
    for sql in [
        "INSERT INTO notes (id, body) VALUES (1, NULL)",
        "UPDATE api_keys SET note = @note WHERE id = 1 THEN RETURN id",
    ] {
        gsql_with(true, sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
    }
}

#[test]
fn mutation_null_cells_and_omitted_columns_refused_only_without_null_filtered() {
    use mutation::Operation::{Insert, InsertOrUpdate, Replace, Update};
    type Operation = fn(mutation::Write) -> mutation::Operation;
    let operations: [(&str, Operation); 4] =
        [("insert", Insert), ("update", Update), ("upsert", InsertOrUpdate), ("replace", Replace)];
    for (name, operation) in operations {
        // A NULL cell in the masked unique column.
        let cells = || write("api_keys", &["id", "secret", "note"], vec![text("1"), null(), text("x")]);
        if name == "insert" {
            mutate(operation(cells())).unwrap();
            assert_eq!(refused(mutate_with(true, operation(cells())), NyCode::MaskedExpression, "null cell").message(), NULL_EQUAL);
        } else {
            refused(mutate_with(true, operation(cells())), NyCode::MaskedExpression, name);
        }
        // The masked unique column left out: a new row gets NULL there; an
        // Update leaves the stored value alone.
        let omitted = || write("api_keys", &["id", "note"], vec![text("1"), text("x")]);
        let filtered = mutate(operation(omitted()));
        let equal = mutate_with(true, operation(omitted()));
        match name {
            "update" => {
                filtered.unwrap();
                equal.unwrap();
            }
            "replace" => {
                // Replace deletes a row a plain child may reference by its masked column.
                refused(filtered, NyCode::MaskedExpression, name);
                refused(equal, NyCode::MaskedExpression, name);
            }
            _ => {
                filtered.unwrap();
                assert_eq!(refused(equal, NyCode::MaskedExpression, name).message(), NULL_EQUAL);
            }
        }
        // A nullable masked key column left out.
        if name != "update" {
            let keyless = || write("vault", &["body"], vec![text("x")]);
            if name != "replace" {
                mutate(operation(keyless())).unwrap();
            }
            refused(mutate_with(true, operation(keyless())), NyCode::MaskedExpression, name);
        }
        mutate_with(true, operation(write("notes", &["id", "body"], vec![text("1"), null()]))).unwrap();
    }
}

const VIA_GENERATED: &str = "column promos.code (read by generated column promos.code_lower) is covered by unique constraint promos_code_lower_key over masked column promos.code_lower; a chosen value would confirm guesses of stored values";
const VIA_GENERATED_NULL: &str = "column promos.code (read by generated column promos.code_lower) is covered by unique constraint promos_code_lower_key over masked column promos.code_lower, which treats NULLs as equal; a NULL, DEFAULT or omitted value would confirm guesses of stored values";

#[test]
fn generated_columns_in_constraints_stand_for_the_columns_they_read() {
    // A chosen value in the source of a generated column under a unique index.
    for sql in [
        "INSERT INTO promos (id, code) VALUES (1, 'guess')",
        "INSERT INTO promos (id, code) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        "UPDATE promos SET code = $1 WHERE id = 1",
    ] {
        assert_eq!(refused(pg(sql), NyCode::MaskedExpression, sql).message(), VIA_GENERATED, "{sql}");
    }
    let guess = "INSERT INTO promos (id, code) VALUES (1, @guess)";
    assert_eq!(refused(gsql(guess), NyCode::MaskedExpression, guess).message(), VIA_GENERATED);
    let cells = || write("promos", &["id", "code"], vec![text("1"), text("guess")]);
    assert_eq!(
        refused(mutate(mutation::Operation::Insert(cells())), NyCode::MaskedExpression, "insert").message(),
        VIA_GENERATED
    );
    // The same kind of source with no constraint on its generated column, and
    // a plain source under a plain generated unique column, still write.
    for sql in [
        "INSERT INTO promos (id, alias, label) VALUES (1, 'x', 'y')",
        "UPDATE promos SET alias = $1, label = $2 WHERE id = 1",
    ] {
        pg(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
    }
    gsql("INSERT INTO promos (id, alias, label) VALUES (1, @alias, @label)").unwrap();
    mutate(mutation::Operation::Insert(write(
        "promos",
        &["id", "alias", "label"],
        vec![text("1"), text("x"), text("y")],
    )))
    .unwrap();
    // NULL, DEFAULT or an omitted source under a NULL-equal index on the
    // generated column is refused; under NULLS DISTINCT it writes.
    for sql in [
        "INSERT INTO promos (id, code) VALUES (1, NULL)",
        "INSERT INTO promos (id, code) VALUES (1, DEFAULT)",
        "INSERT INTO promos (id, label) VALUES (1, 'x')",
    ] {
        pg(sql).unwrap_or_else(|e| panic!("NULLS DISTINCT {sql}: {:?} {}", e.code, e.message()));
        assert_eq!(refused(pg_with(true, sql), NyCode::MaskedExpression, sql).message(), VIA_GENERATED_NULL, "{sql}");
    }
    let null_guess = "INSERT INTO promos (id, code) VALUES (1, NULL)";
    gsql(null_guess).unwrap();
    assert_eq!(refused(gsql_with(true, null_guess), NyCode::MaskedExpression, null_guess).message(), VIA_GENERATED_NULL);
    let null_cell = || write("promos", &["id", "code", "alias", "label"], vec![text("1"), null(), text("x"), text("y")]);
    mutate(mutation::Operation::Insert(null_cell())).unwrap();
    assert_eq!(
        refused(mutate_with(true, mutation::Operation::Insert(null_cell())), NyCode::MaskedExpression, "null cell").message(),
        VIA_GENERATED_NULL
    );
}

/// Writes into keys and foreign keys that mix plain columns with blind
/// columns of one domain, on every route.
mod mixed_keys {
    use super::*;

    #[test]
    fn postgres_writes_into_pairwise_keys() {
        for sql in [
            // A (plain, blind) primary key: plain value and token, simple and
            // extended protocol, ON CONFLICT and RETURNING.
            "INSERT INTO memberships (account_id, email) VALUES ('a1', 'tok')",
            "INSERT INTO memberships (account_id, email, role) VALUES ($1, $2, $3)",
            "INSERT INTO memberships (account_id, email) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            "INSERT INTO memberships (account_id, email) VALUES ($1, $2) RETURNING account_id",
            "UPDATE memberships SET email = $1 WHERE account_id = $2",
            "UPDATE memberships SET account_id = 'a2' WHERE account_id = 'a1'",
            // A composite foreign key pairing plain with plain and blind with
            // blind in one domain.
            "INSERT INTO invites (id, account_id, email) VALUES (1, 'a1', 'tok')",
            "INSERT INTO invites (id, account_id, email) VALUES ($1, $2, $3) RETURNING id",
            "UPDATE invites SET account_id = $1, email = $2 WHERE id = 1",
            // A plain foreign key into a table that also has a blind column.
            "INSERT INTO accounts (id, email) VALUES (1, $1)",
            "UPDATE accounts SET id = 2 WHERE id = 1",
            // Deleting referenced rows of pairwise keys.
            "DELETE FROM memberships WHERE account_id = $1",
            "DELETE FROM accounts WHERE id = 1 RETURNING id",
        ] {
            pg(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
        }
        let plan = pg("INSERT INTO invites (id, account_id, email) VALUES ($1, $2, $3)").unwrap();
        assert_eq!(plan.inputs.len(), 1, "only the blind column's token is decrypted");
    }

    #[test]
    fn postgres_refuses_mismatched_pairs_and_masked_keys() {
        for sql in [
            // A plain column paired with a blind one, either way round.
            "INSERT INTO transfers (id, account_ref) VALUES (1, 'x')",
            "INSERT INTO transfers (id, holder) VALUES ($1, $2)",
            "UPDATE transfers SET account_ref = $1 WHERE id = 1",
            // Blind columns of two domains, paired or in one unique constraint.
            "INSERT INTO rewards (id, account_id) VALUES (1, 'x')",
            "INSERT INTO rewards (id, code) VALUES (1, $1)",
            "INSERT INTO rewards (id, email) VALUES (1, $1)",
            // Deleting or rekeying rows those keys reference.
            "DELETE FROM seats WHERE account_id = 'x'",
            "UPDATE seats SET account_id = 'y' WHERE account_id = 'x'",
            "UPDATE seats SET email = $1 WHERE account_id = 'x'",
        ] {
            refused(pg(sql), NyCode::TokenOutsideDomain, sql);
        }
        assert_eq!(
            refused(pg("INSERT INTO transfers (id, holder) VALUES (1, $1)"), NyCode::TokenOutsideDomain, "message").message(),
            "column transfers.holder is covered by foreign key constraint transfers_seat_fkey, which is not an equality over columns of one blind domain; a written value would confirm guesses of stored values"
        );
        assert_eq!(
            refused(pg("DELETE FROM seats WHERE account_id = $1"), NyCode::TokenOutsideDomain, "message").message(),
            "table seats is referenced by foreign key constraint rewards_seat_fkey, which is not an equality over columns of one blind domain; deleting or rekeying a referenced row would confirm guesses of stored values"
        );
        // A masked column anywhere in the key.
        for sql in [
            "INSERT INTO badges (id, email) VALUES (1, $1)",
            "INSERT INTO badges (id, account_id) VALUES (1, 'x')",
            "UPDATE badges SET account_id = $1 WHERE id = 1",
        ] {
            refused(pg(sql), NyCode::MaskedExpression, sql);
        }
    }

    #[test]
    fn generated_key_columns_reading_mixed_treatments_refuse_tokens() {
        // handles.handle reads a plain and a blind column and is blind in the
        // blind column's domain by an explicit rule: a token under its unique
        // index would be compared through the plain column's value, so it is
        // refused; plain values keep the earlier exemption of exact keys.
        let (snapshot, mut policy) = fixture("public");
        policy.columns.insert(
            ColumnRef { schema: "public".into(), table: "handles".into(), column: "handle".into() },
            Treatment::Blind { domain: DomainName("people".into()) },
        );
        let run = |sql: &str| {
            let statements = PgLowering.lower(sql, &snapshot, &policy, &[]).unwrap();
            check(&statements[0], &policy, &snapshot)
        };
        let error = refused(run("INSERT INTO handles (id, email) VALUES (1, $1)"), NyCode::TokenOutsideDomain, "token");
        assert_eq!(
            error.message(),
            "column handles.email (read by generated column handles.handle) is covered by unique constraint handles_handle_key, which is not an equality over columns of one blind domain; a written value would confirm guesses of stored values"
        );
        run("UPDATE handles SET tenant = $1 WHERE id = 1").unwrap();
    }

    #[test]
    fn unpaired_composite_foreign_keys_keep_the_one_domain_rule() {
        // A loader that cannot read the pairing (the Spanner information
        // schema) leaves a composite key unpaired: it then accepts writes
        // only when every column on both sides is blind in one domain.
        let (snapshot, policy) = fixture("public");
        let mut constraints = snapshot.constraints.clone();
        for c in &mut constraints {
            c.paired = false;
        }
        let snapshot = snapshot.with_constraints(constraints);
        let run = |sql: &str| {
            let statements = PgLowering.lower(sql, &snapshot, &policy, &[]).unwrap();
            check(&statements[0], &policy, &snapshot)
        };
        for sql in [
            "INSERT INTO invites (id, account_id, email) VALUES (1, $1, $2)",
            "INSERT INTO invites (id, account_id) VALUES (1, 'a1')",
            "DELETE FROM memberships WHERE account_id = 'a1'",
        ] {
            refused(run(sql), NyCode::TokenOutsideDomain, sql);
        }
        // Single-column keys are paired whatever the loader knows.
        for sql in [
            "INSERT INTO memberships (account_id, email) VALUES ($1, $2)",
            "INSERT INTO redemptions (id, coupon_code) VALUES (1, $1)",
            "DELETE FROM accounts WHERE id = 1",
        ] {
            run(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
        }
    }

    #[test]
    fn googlesql_dml_writes_into_pairwise_keys() {
        for sql in [
            "INSERT INTO memberships (account_id, email) VALUES (@a, @e)",
            "INSERT INTO memberships (account_id, email) VALUES (@a, @e) THEN RETURN account_id",
            "UPDATE memberships SET email = @e WHERE account_id = @a THEN RETURN role",
            "INSERT INTO invites (id, account_id, email) VALUES (1, @a, @e) THEN RETURN id",
            "INSERT INTO accounts (id, email) VALUES (1, @e)",
            "DELETE FROM memberships WHERE account_id = @a THEN RETURN account_id",
            "DELETE FROM accounts WHERE id = 1",
        ] {
            gsql(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
        }
        for sql in [
            "INSERT INTO transfers (id, account_ref) VALUES (1, @a)",
            "INSERT INTO transfers (id, holder) VALUES (1, @h) THEN RETURN id",
            "INSERT INTO rewards (id, account_id) VALUES (1, @a)",
            "INSERT INTO rewards (id, code) VALUES (1, @c) THEN RETURN id",
            "DELETE FROM seats WHERE account_id = @a",
        ] {
            refused(gsql(sql), NyCode::TokenOutsideDomain, sql);
        }
        for sql in [
            "INSERT INTO badges (id, email) VALUES (1, @e)",
            "INSERT INTO badges (id, account_id) VALUES (1, @a) THEN RETURN id",
        ] {
            refused(gsql(sql), NyCode::MaskedExpression, sql);
        }
    }

    #[test]
    fn mutations_write_into_pairwise_keys() {
        use mutation::Operation::{Delete, Insert, InsertOrUpdate, Replace, Update};
        let operations: [fn(mutation::Write) -> mutation::Operation; 4] =
            [Insert, Update, InsertOrUpdate, Replace];
        for operation in operations {
            let plan = mutate(operation(write("memberships", &["account_id", "email"], vec![text("a1"), text("tok")])))
                .unwrap();
            assert_eq!(plan.inputs.len(), 1, "the same-domain token is decrypted");
            mutate(operation(write("invites", &["id", "account_id", "email"], vec![text("1"), text("a1"), text("tok")])))
                .unwrap();
            mutate(operation(write("accounts", &["id", "email"], vec![text("1"), text("tok")]))).unwrap();
            refused(
                mutate(operation(write("transfers", &["id", "account_ref"], vec![text("1"), text("x")]))),
                NyCode::TokenOutsideDomain,
                "plain paired with blind",
            );
            refused(
                mutate(operation(write("rewards", &["id", "code"], vec![text("1"), text("tok")]))),
                NyCode::TokenOutsideDomain,
                "two domains",
            );
            refused(
                mutate(operation(write("badges", &["id", "email"], vec![text("1"), text("tok")]))),
                NyCode::MaskedExpression,
                "masked in the key",
            );
            // Replace deletes the row a foreign key references.
            let seat = mutate(operation(write("seats", &["account_id", "email"], vec![text("a1"), text("tok")])));
            if matches!(operation(write("seats", &[], vec![])), Replace(_)) {
                refused(seat, NyCode::TokenOutsideDomain, "seat replace");
            } else {
                seat.unwrap();
            }
        }
        let keys = || googleapis_tonic_google_spanner_v1::google::spanner::v1::KeySet {
            keys: vec![ListValue { values: vec![text("a1"), text("tok")] }],
            ..Default::default()
        };
        let delete = |table: &str| {
            mutate(Delete(mutation::Delete {
                table: table.into(),
                key_set: Some(keys()),
            }))
        };
        delete("memberships").unwrap();
        refused(delete("seats"), NyCode::TokenOutsideDomain, "seat delete");
    }
}

/// Bare server-side generators are not values the caller chose: they write
/// into constrained masked columns like DEFAULT, and are never NULL.
mod generators {
    use super::*;

    #[test]
    fn postgres_generators_write_into_masked_keys() {
        for sql in [
            // A masked unique column (simple and extended protocol, ON
            // CONFLICT, RETURNING) and a masked primary key.
            "INSERT INTO api_keys (id, secret) VALUES (1, gen_random_uuid())",
            "INSERT INTO api_keys (id, secret, note) VALUES ($1, gen_random_uuid(), $2) RETURNING id",
            "INSERT INTO api_keys (id, secret) VALUES (1, pg_catalog.gen_random_uuid()) ON CONFLICT DO NOTHING",
            "INSERT INTO vault (code, body) VALUES (nextval('vault_code_seq'), 'x')",
            "INSERT INTO vault (code, body) VALUES (nextval('vault_code_seq'::regclass), $1)",
            "INSERT INTO promos (id, code) VALUES (1, gen_random_uuid())",
        ] {
            pg(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
        }
        // Never NULL, so a NULL-equal key accepts it too (api_keys is left out
        // here: its omitted owner is a NULL under a NULL-equal composite key).
        for sql in [
            "INSERT INTO vault (code, body) VALUES (gen_random_uuid(), 'x')",
            "INSERT INTO vault (code, body) VALUES (nextval('vault_code_seq'), $1) RETURNING body",
            "INSERT INTO promos (id, code, label) VALUES (1, gen_random_uuid(), 'x')",
        ] {
            pg_with(true, sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
        }
        // Mixed with caller input, cast, or not in the bare form: as before.
        for sql in [
            "INSERT INTO api_keys (id, secret) VALUES (1, concat($1, gen_random_uuid()))",
            "INSERT INTO api_keys (id, secret) VALUES (1, gen_random_uuid()::text)",
            "INSERT INTO api_keys (id, secret) VALUES (1, lower($1) || gen_random_uuid())",
            "INSERT INTO api_keys (id, secret) SELECT id, gen_random_uuid() FROM notes",
            "INSERT INTO api_keys (id, secret) VALUES (1, 'guess')",
            "INSERT INTO vault (code, body) VALUES (gen_random_uuid(1), 'x')",
        ] {
            refused(pg(sql), NyCode::MaskedExpression, sql);
        }
        for sql in [
            "INSERT INTO vault (code, body) VALUES (nextval($1), 'x')",
            "INSERT INTO vault (code, body) VALUES (nextval(lower('s')), 'x')",
            "INSERT INTO vault (code, body) VALUES (nextval('s'::text), 'x')",
        ] {
            refused(pg(sql), NyCode::NotAnalysable, sql);
        }
        // Rekeying a referenced row is refused whatever the new value.
        assert!(
            refused(pg("UPDATE api_keys SET secret = gen_random_uuid() WHERE id = 1"), NyCode::MaskedExpression, "rekey")
                .message()
                .contains("referenced by foreign key")
        );
        // A blind column takes only tokens, so a generated value there is
        // refused by the blind-write rule, before any constraint check.
        refused(pg("INSERT INTO coupons (id, code) VALUES (1, gen_random_uuid())"), NyCode::BlindOperation, "blind");
    }

    #[test]
    fn postgres_generators_are_plain_values_elsewhere() {
        pg("SELECT gen_random_uuid(), nextval('notes_id_seq')").unwrap();
        pg("INSERT INTO notes (id, body) VALUES (nextval('notes_id_seq'), gen_random_uuid())").unwrap();
        refused(pg("SELECT id FROM coupons WHERE code = gen_random_uuid()"), NyCode::BlindOperation, "blind equality");
        // A user routine of the same name is not the generator.
        let (snapshot, policy) = fixture("public");
        let snapshot = snapshot.with_user_routines(vec!["nextval".into()]);
        let statements = PgLowering.lower("INSERT INTO vault (code) VALUES (nextval('s'))", &snapshot, &policy, &[]);
        assert_eq!(statements.unwrap_err().code, NyCode::NotAnalysable);
    }

    #[test]
    fn googlesql_generators_write_into_masked_keys() {
        for sql in [
            "INSERT INTO api_keys (id, secret) VALUES (1, GENERATE_UUID())",
            "INSERT INTO api_keys (id, secret, note) VALUES (@id, GENERATE_UUID(), @note) THEN RETURN id",
            "INSERT INTO vault (code, body) VALUES (generate_uuid(), 'x') THEN RETURN body",
            "INSERT INTO api_keys (id, secret) VALUES (1, PENDING_COMMIT_TIMESTAMP())",
            "INSERT INTO vault (code, body) VALUES (GET_NEXT_SEQUENCE_VALUE(SEQUENCE vault_seq), 'x')",
            "INSERT INTO vault (code, body) VALUES (GET_NEXT_SEQUENCE_VALUE(SEQUENCE vault_seq), 'x') THEN RETURN body",
        ] {
            gsql(sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
        }
        for sql in [
            "INSERT INTO vault (code, body) VALUES (GENERATE_UUID(), @body) THEN RETURN body",
            "INSERT INTO vault (code, body) VALUES (PENDING_COMMIT_TIMESTAMP(), 'x')",
        ] {
            gsql_with(true, sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
        }
        for sql in [
            "INSERT INTO api_keys (id, secret) VALUES (1, CONCAT(@p, GENERATE_UUID()))",
            "INSERT INTO api_keys (id, secret) VALUES (1, LOWER(GENERATE_UUID())) THEN RETURN id",
            "INSERT INTO api_keys (id, secret) VALUES (1, @guess)",
        ] {
            refused(gsql(sql), NyCode::MaskedExpression, sql);
        }
        assert!(
            refused(gsql("UPDATE api_keys SET secret = GENERATE_UUID() WHERE id = 1"), NyCode::MaskedExpression, "rekey")
                .message()
                .contains("referenced by foreign key")
        );
        refused(gsql("INSERT INTO coupons (id, code) VALUES (1, GENERATE_UUID())"), NyCode::BlindOperation, "blind");
        // PENDING_COMMIT_TIMESTAMP with arguments is no generator.
        let sql = "INSERT INTO vault (code, body) VALUES (PENDING_COMMIT_TIMESTAMP(@p), 'x')";
        refused(gsql(sql), NyCode::NotAnalysable, sql);
    }

    #[test]
    fn mutations_carry_values_not_generators() {
        // A non-TIMESTAMP cell carries the placeholder as caller-written text.
        refused(
            mutate(mutation::Operation::Insert(write(
                "api_keys",
                &["id", "secret"],
                vec![text("1"), text("spanner.commit_timestamp()")],
            ))),
            NyCode::MaskedExpression,
            "placeholder",
        );
    }
}

/// A Spanner composite foreign key whose columns are all STRING: column types
/// cannot pair it, the database DDL can.
mod spanner_ddl_pairing {
    use super::*;
    use crate::schema::{
        constraints::{SpannerConstraintRows, spanner_coverage},
        spanner_ddl::DdlDialect,
    };

    fn cells(values: &[&str]) -> Vec<Option<String>> {
        values.iter().map(|v| Some((*v).to_owned())).collect()
    }
    /// shops (shop_id plain, owner_id blind in "people") referenced by
    /// coupons (owner_ref blind in `owner_domain`, shop_ref plain), the
    /// foreign key read from the information schema and, when given, the DDL.
    fn setup(owner_domain: &str, ddl: Option<&str>) -> (Snapshot, Policy) {
        let column = |name: &str, ty: ColumnType| Column {
            name: name.into(),
            ty,
            nullable: false,
            generated: None,
            default: None,
        };
        let relations = vec![
            Relation {
                schema: "".into(),
                name: "shops".into(),
                kind: RelationKind::Table,
                columns: vec![column("shop_id", ColumnType::Text), column("owner_id", ColumnType::Text)],
                view_definition: None,
                primary_key: vec!["shop_id".into(), "owner_id".into()],
            },
            Relation {
                schema: "".into(),
                name: "coupons".into(),
                kind: RelationKind::Table,
                columns: vec![
                    column("id", ColumnType::Int8),
                    column("owner_ref", ColumnType::Text),
                    column("shop_ref", ColumnType::Text),
                ],
                view_definition: None,
                primary_key: vec!["id".into()],
            },
        ];
        let mut constraint = cells(&["", "coupons", "", "fk_coupons_shop", "FOREIGN KEY"]);
        constraint.push(None);
        let rows = SpannerConstraintRows {
            constraints: vec![constraint],
            key_columns: vec![
                cells(&["", "fk_coupons_shop", "", "coupons", "owner_ref", "1"]),
                cells(&["", "fk_coupons_shop", "", "coupons", "shop_ref", "2"]),
            ],
            usage: vec![
                cells(&["", "fk_coupons_shop", "", "shops", "shop_id"]),
                cells(&["", "fk_coupons_shop", "", "shops", "owner_id"]),
            ],
            ddl: ddl.map(|clause| (DdlDialect::GoogleSql, vec![format!("ALTER TABLE coupons ADD CONSTRAINT fk_coupons_shop {clause}")])),
            ..Default::default()
        };
        let constraints = spanner_coverage(&relations, &rows).unwrap();
        let mut policy = Policy {
            retired_domains: Default::default(),
            json_filters: Default::default(),
            allow_masked_key_writes: Default::default(),
            columns: BTreeMap::new(),
            domains: BTreeMap::new(),
            snapshot_max_age_ms: 0,
            readlog: ReadLogSink::Stdout,
        };
        for (table, column, domain) in [
            ("shops", "shop_id", None),
            ("shops", "owner_id", Some("people")),
            ("coupons", "id", None),
            ("coupons", "owner_ref", Some(owner_domain)),
            ("coupons", "shop_ref", None),
        ] {
            policy.columns.insert(
                ColumnRef { schema: "".into(), table: table.into(), column: column.into() },
                match domain {
                    None => Treatment::Show,
                    Some(domain) => Treatment::Blind { domain: DomainName(domain.into()) },
                },
            );
        }
        let snapshot = Snapshot::new(relations, vec![], vec!["".into()], 0).with_constraints(constraints);
        let policy = crate::policy::effective::legacy_policy(policy, &snapshot);
        (snapshot, policy)
    }
    const INSERT: &str = "INSERT INTO coupons (id, owner_ref, shop_ref) VALUES (1, @o, @s)";
    const DELETE: &str = "DELETE FROM shops WHERE shop_id = @s";
    fn run(setup: &(Snapshot, Policy), sql: &str) -> Result<RewritePlan, Refusal> {
        let (statement, _) = lower_gsql(sql, &setup.0, &setup.1)?;
        check(&statement, &setup.1, &setup.0)
    }
    fn insert_mutation(setup: &(Snapshot, Policy)) -> Result<RewritePlan, Refusal> {
        let lowered = lower_mutation(
            &Mutation {
                operation: Some(mutation::Operation::Insert(write(
                    "coupons",
                    &["id", "owner_ref", "shop_ref"],
                    vec![text("1"), text("tok"), text("s1")],
                ))),
            },
            &setup.0,
            &setup.1,
        )?;
        check(&lowered.stmt, &setup.1, &setup.0)
    }

    #[test]
    fn ddl_pairing_allows_plain_and_same_domain_pairs() {
        let paired = setup("people", Some("FOREIGN KEY (shop_ref, owner_ref) REFERENCES shops (shop_id, owner_id)"));
        for sql in [INSERT, DELETE, "UPDATE coupons SET owner_ref = @o, shop_ref = @s WHERE id = 1"] {
            run(&paired, sql).unwrap_or_else(|e| panic!("{sql}: {:?} {}", e.code, e.message()));
        }
        let plan = insert_mutation(&paired).unwrap();
        assert_eq!(plan.inputs.len(), 1, "only the blind column's token is decrypted");
    }

    #[test]
    fn mismatched_or_unknown_pairings_are_refused() {
        for (what, setup) in [
            // The child's domain differs from the referenced column's.
            ("other domain", setup("accounts", Some("FOREIGN KEY (shop_ref, owner_ref) REFERENCES shops (shop_id, owner_id)"))),
            // The DDL pairs the blind column with the plain one, and the plain
            // with the blind: names alone would have paired them otherwise.
            ("crossed", setup("people", Some("FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (shop_id, owner_id)"))),
            // No readable DDL: the one-domain rule refuses the mixed key.
            ("no ddl", setup("people", None)),
        ] {
            refused(run(&setup, INSERT), NyCode::TokenOutsideDomain, what);
            refused(run(&setup, DELETE), NyCode::TokenOutsideDomain, what);
            refused(insert_mutation(&setup), NyCode::TokenOutsideDomain, what);
        }
    }
}


/// Operator-granted constraint disclosure is separate from labels and permissions.
mod masked_key_opt_in {
    use super::*;

    fn col(schema: &str, table: &str, column: &str) -> ColumnRef {
        ColumnRef { schema: schema.into(), table: table.into(), column: column.into() }
    }
    fn allow(policy: &mut Policy, schema: &str, table: &str, column: &str) {
        policy.allow_masked_key_writes.insert(col(schema, table, column));
    }
    fn sql(snapshot: &Snapshot, policy: &Policy, query: &str) -> Result<RewritePlan, Refusal> {
        if snapshot.relations[0].schema.is_empty() {
            let (statement, _) = lower_gsql(query, snapshot, policy)?;
            check(&statement, policy, snapshot)
        } else {
            let statements = PgLowering.lower(query, snapshot, policy, &[])?;
            check(&statements[0], policy, snapshot)
        }
    }
    #[test]
    fn single_column_opt_in_allows_writes_but_preserves_mask_and_expression_checks() {
        for (schema, spanner_pg) in [("public", false), ("public", true), ("", false)] {
            let (mut snapshot, mut policy) = fixture(schema);
            snapshot.spanner_pg = spanner_pg;
            let query = "INSERT INTO api_keys (id, secret) VALUES (1, 'new-key')";
            refused(sql(&snapshot, &policy, query), NyCode::MaskedExpression, query);
            allow(&mut policy, schema, "api_keys", "secret");
            assert!(sql(&snapshot, &policy, query).is_ok());
            assert!(sql(&snapshot, &policy, "UPDATE api_keys SET secret = 'new-key' WHERE id = 1").is_ok());
            let plan = sql(&snapshot, &policy, "SELECT secret FROM api_keys").unwrap();
            assert!(matches!(plan.outputs[0], super::super::OutputRewrite::Mask { .. }));
            for query in ["SELECT id FROM api_keys WHERE secret = 'new-key'",
                "UPDATE api_keys SET secret = secret WHERE id = 1",
                "INSERT INTO notes (body) SELECT secret FROM api_keys"] {
                refused(sql(&snapshot, &policy, query), NyCode::MaskedExpression, query);
            }
            // A different masked key and blind restrictions remain independent.
            refused(sql(&snapshot, &policy, "INSERT INTO vault (code) VALUES ('new-key')"), NyCode::MaskedExpression, "other column");
            let blind_error = if schema.is_empty() { NyCode::TokenNotValid } else { NyCode::TokenOutsideDomain };
            refused(sql(&snapshot, &policy, "INSERT INTO coupons (hint) VALUES ('value')"), blind_error, "blind check");
        }
    }
    #[test]
    fn native_mutations_use_the_same_opt_in() {
        let (snapshot, mut policy) = fixture("");
        allow(&mut policy, "", "api_keys", "secret");
        for operation in [
            mutation::Operation::Insert(write("api_keys", &["id", "secret"], vec![text("1"), text("new-key")])),
            mutation::Operation::Update(write("api_keys", &["id", "secret"], vec![text("1"), text("new-key")])),
            mutation::Operation::Replace(write("api_keys", &["id", "secret"], vec![text("1"), text("new-key")])),
            mutation::Operation::InsertOrUpdate(write("api_keys", &["id", "secret"], vec![text("1"), text("new-key")])),
        ] {
            let lowered = lower_mutation(&Mutation { operation: Some(operation) }, &snapshot, &policy).unwrap();
            assert!(check(&lowered.stmt, &policy, &snapshot).is_ok());
        }
    }
    #[test]
    fn composite_keys_require_every_masked_column_even_for_null_default_and_omitted() {
        for schema in ["public", ""] {
            for nulls_equal in [false, true] {
                let (snapshot, mut policy) = fixture_with(schema, nulls_equal);
                let constraints = vec![ConstraintCoverage {
                    schema: schema.into(), table: "api_keys".into(), kind: ConstraintKind::Unique,
                    name: "secret_owner_unique".into(), columns: vec!["secret".into(), "owner".into()],
                    other: vec![], inexact: false, nulls_equal, paired: false,
                }];
                let snapshot = snapshot.with_constraints(constraints);
                policy.columns.insert(col(schema, "api_keys", "owner"), Treatment::Masked { placeholder: None });
                allow(&mut policy, schema, "api_keys", "secret");
                for query in ["INSERT INTO api_keys (secret, owner) VALUES ('key', 'owner')",
                    "UPDATE api_keys SET secret = 'key' WHERE id = 1"] {
                    refused(sql(&snapshot, &policy, query), NyCode::MaskedExpression, query);
                }
                if nulls_equal {
                    for query in ["INSERT INTO api_keys (secret, owner) VALUES (NULL, NULL)",
                        "INSERT INTO api_keys (id) VALUES (1)"] {
                        refused(sql(&snapshot, &policy, query), NyCode::MaskedExpression, query);
                    }
                    if schema == "public" {
                        refused(sql(&snapshot, &policy, "INSERT INTO api_keys (secret) VALUES (DEFAULT)"), NyCode::MaskedExpression, "default");
                    }
                }
                let native_null = |policy: &Policy| {
                    let operation = mutation::Operation::Insert(write("api_keys", &["id"], vec![text("1")]));
                    let lowered = lower_mutation(&Mutation { operation: Some(operation) }, &snapshot, policy).unwrap();
                    check(&lowered.stmt, policy, &snapshot)
                };
                let warnings = crate::policy::validate::constraint_warnings(&policy, &snapshot);
                assert!(warnings.iter().any(|w| w.message.contains("refused")));
                if schema.is_empty() && nulls_equal {
                    refused(native_null(&policy), NyCode::MaskedExpression, "native omitted masked key");
                }
                allow(&mut policy, schema, "api_keys", "owner");
                let warnings = crate::policy::validate::constraint_warnings(&policy, &snapshot);
                assert!(!warnings.iter().any(|w| w.message.contains("refused")));
                assert_eq!(warnings.len(), 2);
                if schema.is_empty() { assert!(native_null(&policy).is_ok()); }
                for query in ["INSERT INTO api_keys (secret, owner) VALUES ('key', 'owner')",
                    "INSERT INTO api_keys (secret, owner) VALUES (NULL, NULL)",
                    "INSERT INTO api_keys (id) VALUES (1)"] {
                    assert!(sql(&snapshot, &policy, query).is_ok(), "{query}");
                }
                if schema == "public" {
                    assert!(sql(&snapshot, &policy, "INSERT INTO api_keys (secret) VALUES (DEFAULT)").is_ok());
                }
            }
        }
    }
    #[test]
    fn composite_foreign_keys_require_opt_in_on_both_sides_paired_or_unpaired() {
        for schema in ["public", ""] {
            for paired in [false, true] {
                let (snapshot, mut policy) = fixture(schema);
                let parent = col(schema, "api_keys", "secret");
                let child = col(schema, "redemptions", "key_secret");
                policy.columns.insert(child.clone(), Treatment::Masked { placeholder: None });
                let fk = |referenced| ConstraintCoverage {
                    schema: schema.into(), table: if referenced { "api_keys" } else { "redemptions" }.into(),
                    kind: if referenced { ConstraintKind::FkReferenced } else { ConstraintKind::FkReferencing },
                    name: "composite_fk".into(),
                    columns: if referenced { vec!["secret".into(), "owner".into()] } else { vec!["key_secret".into(), "id".into()] },
                    other: if referenced { vec![child.clone(), col(schema, "redemptions", "id")] } else { vec![parent.clone(), col(schema, "api_keys", "owner")] },
                    inexact: false, nulls_equal: false, paired,
                };
                let snapshot = snapshot.with_constraints(vec![fk(false), fk(true)]);
                let queries = ["INSERT INTO redemptions (id, key_secret) VALUES (1, 'key')",
                    "UPDATE api_keys SET secret = 'key' WHERE id = 1", "DELETE FROM api_keys WHERE id = 1"];
                let native = |policy: &Policy| {
                    let operation = mutation::Operation::Insert(write("redemptions", &["id", "key_secret"], vec![text("1"), text("key")]));
                    let lowered = lower_mutation(&Mutation { operation: Some(operation) }, &snapshot, policy).unwrap();
                    check(&lowered.stmt, policy, &snapshot)
                };
                for first in [parent.clone(), child.clone()] {
                    policy.allow_masked_key_writes.clear();
                    policy.allow_masked_key_writes.insert(first);
                    for query in queries {
                        refused(sql(&snapshot, &policy, query), NyCode::MaskedExpression, query);
                    }
                    if schema.is_empty() {
                        refused(native(&policy), NyCode::MaskedExpression, "native composite FK");
                    }
                }
                policy.allow_masked_key_writes.extend([parent, child]);
                if schema.is_empty() { assert!(native(&policy).is_ok()); }
                for query in queries {
                    assert!(sql(&snapshot, &policy, query).is_ok(), "{query} paired={paired}");
                }
            }
        }
    }
    #[test]
    fn unresolved_foreign_keys_and_generated_masks_do_not_inherit_opt_in() {
        let (snapshot, mut policy) = fixture("public");
        allow(&mut policy, "public", "api_keys", "secret");
        let mut constraints = snapshot.constraints.clone();
        let fk = constraints.iter_mut().find(|c| c.name == "redemptions_key_fkey" && c.kind == ConstraintKind::FkReferencing).unwrap();
        fk.other.clear();
        let snapshot = snapshot.with_constraints(constraints);
        refused(sql(&snapshot, &policy, "INSERT INTO redemptions (key_secret) VALUES ('key')"), NyCode::MaskedExpression, "unknown side");
        let child = col("public", "redemptions", "key_secret");
        policy.columns.insert(child.clone(), Treatment::Masked { placeholder: None });
        let delete = "DELETE FROM notes WHERE id = 1";
        refused(sql(&snapshot, &policy, delete), NyCode::MaskedExpression, "unresolved masked FK before opt-in");
        policy.allow_masked_key_writes.insert(child);
        refused(sql(&snapshot, &policy, delete), NyCode::MaskedExpression, "unresolved masked FK after opt-in");
        allow(&mut policy, "public", "promos", "code");
        refused(sql(&snapshot, &policy, "INSERT INTO promos (code) VALUES ('key')"), NyCode::MaskedExpression, "generated mask");
        // The generated column requires its own explicit mask and acknowledgement.
        let generated = col("public", "promos", "code_lower");
        policy.columns.insert(generated.clone(), Treatment::Masked { placeholder: None });
        policy.allow_masked_key_writes.insert(generated);
        assert!(sql(&snapshot, &policy, "INSERT INTO promos (code) VALUES ('key')").is_ok());
    }
}
