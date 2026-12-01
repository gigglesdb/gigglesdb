//! Fixed names-only GoogleSQL metadata; never part of the policy snapshot.
use crate::{
    schema::{Column, Relation, RelationKind},
    value::ColumnType,
};

pub(super) fn is_schema(schema: &str) -> bool {
    schema.eq_ignore_ascii_case("INFORMATION_SCHEMA")
}
pub(super) fn is_system(schema: &str) -> bool {
    schema.eq_ignore_ascii_case("SPANNER_SYS")
}

// Deliberately enumerate every column. Upstream additions cannot widen a query.
// Source: https://docs.cloud.google.com/spanner/docs/information-schema
pub(super) const VIEWS: &[(&str, &str)] = &[
    ("SCHEMATA", "CATALOG_NAME SCHEMA_NAME"),
    (
        "TABLES",
        "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME TABLE_TYPE PARENT_TABLE_NAME ON_DELETE_ACTION SPANNER_STATE",
    ),
    (
        "COLUMNS",
        "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME COLUMN_NAME ORDINAL_POSITION DATA_TYPE IS_NULLABLE SPANNER_TYPE IS_GENERATED IS_STORED IS_HIDDEN SPANNER_STATE IS_IDENTITY IDENTITY_GENERATION IDENTITY_KIND",
    ),
    (
        "INDEXES",
        "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME INDEX_NAME INDEX_TYPE PARENT_TABLE_NAME IS_UNIQUE IS_NULL_FILTERED INDEX_STATE SPANNER_IS_MANAGED",
    ),
    (
        "INDEX_COLUMNS",
        "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME INDEX_NAME COLUMN_NAME ORDINAL_POSITION COLUMN_ORDERING IS_NULLABLE SPANNER_TYPE",
    ),
    (
        "TABLE_CONSTRAINTS",
        "CONSTRAINT_CATALOG CONSTRAINT_SCHEMA CONSTRAINT_NAME TABLE_CATALOG TABLE_SCHEMA TABLE_NAME CONSTRAINT_TYPE IS_DEFERRABLE INITIALLY_DEFERRED ENFORCED",
    ),
    (
        "KEY_COLUMN_USAGE",
        "CONSTRAINT_CATALOG CONSTRAINT_SCHEMA CONSTRAINT_NAME TABLE_CATALOG TABLE_SCHEMA TABLE_NAME COLUMN_NAME ORDINAL_POSITION POSITION_IN_UNIQUE_CONSTRAINT",
    ),
    (
        "REFERENTIAL_CONSTRAINTS",
        "CONSTRAINT_CATALOG CONSTRAINT_SCHEMA CONSTRAINT_NAME UNIQUE_CONSTRAINT_CATALOG UNIQUE_CONSTRAINT_SCHEMA UNIQUE_CONSTRAINT_NAME MATCH_OPTION UPDATE_RULE DELETE_RULE SPANNER_STATE",
    ),
    (
        "CONSTRAINT_TABLE_USAGE",
        "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME CONSTRAINT_CATALOG CONSTRAINT_SCHEMA CONSTRAINT_NAME",
    ),
    (
        "CONSTRAINT_COLUMN_USAGE",
        "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME COLUMN_NAME CONSTRAINT_CATALOG CONSTRAINT_SCHEMA CONSTRAINT_NAME",
    ),
    (
        "VIEWS",
        "TABLE_CATALOG TABLE_SCHEMA TABLE_NAME SECURITY_TYPE",
    ),
    ("SEQUENCES", "CATALOG SCHEMA NAME DATA_TYPE"),
    (
        "CHANGE_STREAMS",
        "CHANGE_STREAM_CATALOG CHANGE_STREAM_SCHEMA CHANGE_STREAM_NAME",
    ),
    (
        "CHANGE_STREAM_TABLES",
        "CHANGE_STREAM_CATALOG CHANGE_STREAM_SCHEMA CHANGE_STREAM_NAME TABLE_CATALOG TABLE_SCHEMA TABLE_NAME",
    ),
    (
        "CHANGE_STREAM_COLUMNS",
        "CHANGE_STREAM_CATALOG CHANGE_STREAM_SCHEMA CHANGE_STREAM_NAME TABLE_CATALOG TABLE_SCHEMA TABLE_NAME COLUMN_NAME",
    ),
    (
        "SPANNER_STATISTICS",
        "CATALOG_NAME SCHEMA_NAME PACKAGE_NAME",
    ),
];

pub(super) fn relation(table: &str) -> Option<Relation> {
    let (name, columns) = VIEWS
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(table))?;
    Some(Relation {
        schema: "INFORMATION_SCHEMA".into(),
        name: (*name).into(),
        kind: RelationKind::Other,
        columns: columns
            .split_ascii_whitespace()
            .map(|name| Column {
                name: name.into(),
                ty: match name {
                    "ORDINAL_POSITION" | "POSITION_IN_UNIQUE_CONSTRAINT" => ColumnType::Int8,
                    "IS_UNIQUE" | "IS_NULL_FILTERED" | "SPANNER_IS_MANAGED" => ColumnType::Bool,
                    _ => ColumnType::Text,
                },
                nullable: true,
                generated: None,
                default: None,
            })
            .collect(),
        primary_key: vec![],
        view_definition: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        dialect::{Lowering, googlesql::lower_gsql, pg::PgLowering},
        error::NyCode,
        ir::{Label, OutputRewrite, check::check},
        policy::{Policy, ReadLogSink, Treatment},
        schema::{ColumnRef, Snapshot},
    };

    fn fixture() -> (Snapshot, Policy) {
        let relation = Relation {
            schema: "".into(),
            name: "records".into(),
            kind: RelationKind::Table,
            columns: vec![Column {
                name: "id".into(),
                ty: ColumnType::Text,
                nullable: true,
                generated: None,
                default: None,
            }],
            primary_key: vec![],
            view_definition: None,
        };
        let snapshot = Snapshot::new(vec![relation], vec![], vec!["".into()], 0);
        let policy = Policy {
            retired_domains: Default::default(),
            json_filters: Default::default(),
            columns: [(
                ColumnRef {
                    schema: "".into(),
                    table: "records".into(),
                    column: "id".into(),
                },
                Treatment::Show,
            )]
            .into(),
            domains: Default::default(),
            snapshot_max_age_ms: 0,
            readlog: ReadLogSink::Stdout,
        };
        (snapshot, policy)
    }
    #[test]
    fn every_builtin_column_is_plain_without_policy_or_snapshot_entries() {
        let (mut snapshot, mut policy) = fixture();
        snapshot.relations.clear();
        policy.columns.clear();
        let before = serde_json::to_vec(&snapshot).unwrap();
        for (name, columns) in VIEWS {
            let projection = columns
                .split_ascii_whitespace()
                .map(|c| format!("`{c}`"))
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!("SELECT {projection} FROM `information_schema`.`{name}`");
            let (statement, params) =
                lower_gsql(&sql, &snapshot, &policy).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            assert!(params.is_empty());
            assert!(statement.canonical_sql.is_none());
            assert!(statement.outputs.iter().all(|o| o.label == Label::Plain));
            let plan = check(&statement, &policy, &snapshot).unwrap();
            assert!(
                plan.outputs
                    .iter()
                    .all(|o| matches!(o, OutputRewrite::Pass))
            );
            assert!(plan.inputs.is_empty());
            assert_eq!(crate::ir::rewrite::splice(&sql, &[]).unwrap(), sql);
        }
        assert_eq!(serde_json::to_vec(&snapshot).unwrap(), before);
        policy.columns.insert(
            ColumnRef {
                schema: "INFORMATION_SCHEMA".into(),
                table: "TABLES".into(),
                column: "TABLE_NAME".into(),
            },
            Treatment::Masked { placeholder: None },
        );
        let statement = lower_gsql(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES",
            &snapshot,
            &policy,
        )
        .unwrap()
        .0;
        assert_eq!(statement.outputs[0].label, Label::Plain);
    }
    #[test]
    fn catalog_queries_aliases_ctes_joins_and_plain_parameters_are_supported() {
        let (s, p) = fixture();
        for sql in [
            "SELECT table_name FROM information_schema.tables WHERE table_schema=@schema ORDER BY table_name LIMIT 2",
            "SELECT t.TABLE_NAME FROM `INFORMATION_SCHEMA.TABLES` t",
            "SELECT t.TABLE_NAME,c.COLUMN_NAME FROM INFORMATION_SCHEMA.TABLES t JOIN INFORMATION_SCHEMA.COLUMNS c ON t.TABLE_NAME=c.TABLE_NAME",
            "WITH c AS (SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES) SELECT TABLE_NAME FROM c",
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES UNION ALL SELECT TABLE_NAME FROM INFORMATION_SCHEMA.COLUMNS",
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES",
        ] {
            let statement = lower_gsql(sql, &s, &p)
                .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
                .0;
            assert!(check(&statement, &p, &s).unwrap().inputs.is_empty());
        }
    }
    #[test]
    fn stars_and_expression_columns_refuse_ny005() {
        let (s, p) = fixture();
        for sql in [
            "SELECT * FROM INFORMATION_SCHEMA.TABLES",
            "SELECT t.* FROM INFORMATION_SCHEMA.TABLES t",
            "SELECT * FROM (SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES) t",
            "WITH c AS (SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES) SELECT c.* FROM c",
            "SELECT COLUMN_DEFAULT FROM INFORMATION_SCHEMA.COLUMNS",
            "SELECT GENERATION_EXPRESSION FROM INFORMATION_SCHEMA.COLUMNS",
            "SELECT ON_UPDATE_EXPRESSION FROM INFORMATION_SCHEMA.COLUMNS",
            "SELECT VIEW_DEFINITION FROM INFORMATION_SCHEMA.VIEWS",
            "SELECT ROW_DELETION_POLICY_EXPRESSION FROM INFORMATION_SCHEMA.TABLES",
            "SELECT FILTER_EXPRESSION FROM INFORMATION_SCHEMA.INDEXES",
            "SELECT INDEX_FILTER FROM INFORMATION_SCHEMA.INDEXES",
            "SELECT PROTO_BUNDLE FROM INFORMATION_SCHEMA.SCHEMATA",
            "SELECT FUTURE_COLUMN FROM INFORMATION_SCHEMA.TABLES",
            "SELECT t.VIEW_DEFINITION FROM INFORMATION_SCHEMA.VIEWS t",
        ] {
            assert_eq!(
                lower_gsql(sql, &s, &p).unwrap_err().code,
                NyCode::MaskedExpression,
                "{sql}"
            );
        }
    }
    #[test]
    fn excluded_views_mixed_relations_writes_and_system_schemas_refuse() {
        let (mut s, p) = fixture();
        s.relations.push(Relation {
            schema: "".into(),
            name: "record_view".into(),
            kind: RelationKind::View,
            columns: s.relations[0].columns.clone(),
            primary_key: vec![],
            view_definition: Some("SELECT id FROM records".into()),
        });
        for view in [
            "CHECK_CONSTRAINTS",
            "COLUMN_OPTIONS",
            "DATABASE_OPTIONS",
            "TABLE_OPTIONS",
            "INDEX_OPTIONS",
            "ROLES",
            "ROLE_GRANTEES",
            "TABLE_PRIVILEGES",
            "COLUMN_PRIVILEGES",
            "ROUTINES",
            "PARAMETERS",
            "ROUTINE_OPTIONS",
            "PROPERTY_GRAPHS",
            "MODELS",
            "MODEL_COLUMNS",
            "MODEL_OPTIONS",
            "CHANGE_STREAM_OPTIONS",
            "SEQUENCE_OPTIONS",
        ] {
            let sql = format!("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.{view}");
            assert_eq!(
                lower_gsql(&sql, &s, &p).unwrap_err().code,
                NyCode::NotAnalysable,
                "{sql}"
            );
        }
        for sql in [
            "SELECT t.TABLE_NAME FROM INFORMATION_SCHEMA.TABLES t JOIN records r ON t.TABLE_NAME=r.id",
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE EXISTS (SELECT id FROM records)",
            "WITH c AS (SELECT id FROM records) SELECT t.TABLE_NAME FROM INFORMATION_SCHEMA.TABLES t JOIN c ON t.TABLE_NAME=c.id",
            "SELECT t.TABLE_NAME FROM INFORMATION_SCHEMA.TABLES t JOIN record_view r ON t.TABLE_NAME=r.id",
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES UNION ALL SELECT id FROM records",
            "INSERT INTO records(id) SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES",
            "UPDATE INFORMATION_SCHEMA.TABLES SET TABLE_NAME='x'",
            "DELETE FROM INFORMATION_SCHEMA.TABLES",
            "INSERT INTO INFORMATION_SCHEMA.TABLES(TABLE_NAME) VALUES ('x')",
            "SELECT QUERY_TEXT FROM SPANNER_SYS.QUERY_STATS_TOP_MINUTE",
            "SELECT QUERY_TEXT FROM `spanner_sys`.`query_stats_top_minute`",
            "SELECT QUERY_TEXT FROM `SPANNER_SYS.QUERY_STATS_TOP_MINUTE`",
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES@{FORCE_INDEX=_BASE_TABLE}",
        ] {
            assert_eq!(
                lower_gsql(sql, &s, &p).unwrap_err().code,
                NyCode::NotAnalysable,
                "{sql}"
            );
        }
        s.spanner_pg = true;
        for sql in [
            "SELECT table_name FROM information_schema.tables",
            "SELECT query_text FROM spanner_sys.query_stats_top_minute",
        ] {
            assert_eq!(
                PgLowering.lower(sql, &s, &p, &[]).unwrap_err().code,
                NyCode::NotAnalysable
            );
        }
    }
    #[test]
    fn captured_or_policy_metadata_cannot_extend_the_builtin_catalog() {
        let (mut s, p) = fixture();
        s.relations.push(Relation {
            schema: "INFORMATION_SCHEMA".into(),
            name: "TABLES".into(),
            kind: RelationKind::Table,
            columns: vec![Column {
                name: "VIEW_DEFINITION".into(),
                ty: ColumnType::Text,
                nullable: true,
                generated: None,
                default: None,
            }],
            primary_key: vec![],
            view_definition: None,
        });
        assert_eq!(
            lower_gsql(
                "SELECT VIEW_DEFINITION FROM INFORMATION_SCHEMA.TABLES",
                &s,
                &p
            )
            .unwrap_err()
            .code,
            NyCode::MaskedExpression
        );
        s.relations.push(Relation {
            schema: "SPANNER_SYS".into(),
            name: "QUERY_STATS_TOP_MINUTE".into(),
            kind: RelationKind::Table,
            columns: s.relations[0].columns.clone(),
            primary_key: vec![],
            view_definition: None,
        });
        assert_eq!(
            lower_gsql("SELECT id FROM SPANNER_SYS.QUERY_STATS_TOP_MINUTE", &s, &p)
                .unwrap_err()
                .code,
            NyCode::NotAnalysable
        );
    }
}
