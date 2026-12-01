// Native RPC integration with a loopback upstream; keys never reach audit text.
async fn indexed_fixture() -> (Fixture, Arc<Mutex<Vec<ReadLogRecord>>>) {
    let (f, records) = audited_fixture().await;
    let mut snapshot = (**f.svc.ctx.snapshot.read().unwrap()).clone();
    let table = &mut snapshot.relations[0];
    for name in ["id", "country", "hidden"] {
        table.columns.push(Column {
            name: name.into(),
            ty: ColumnType::Text,
            nullable: true,
            generated: None,
            default: None,
        });
    }
    table.primary_key = vec!["id".into()];
    snapshot.spanner_indexes.push(crate::schema::SpannerIndex {
        schema: "".into(),
        table: "customers".into(),
        name: "by_country".into(),
        index_type: "INDEX".into(),
        key_columns: vec!["country".into()],
        null_filtered: false, enforced_unique: false,
    });
    let mut policy = (**f.svc.ctx.policy.read().unwrap()).clone();
    for column in ["id", "country"] {
        policy.columns.insert(
            ColumnRef {
                schema: "".into(),
                table: "customers".into(),
                column: column.into(),
            },
            Treatment::Show,
        );
    }
    // The live context holds a complete effective policy, not sparse file
    // rules. Compile the unlisted column's Tokenize default as production does.
    let doc = crate::policy::PolicyDocument {
        policy: policy.clone(),
        version: crate::policy::PolicyVersion::V2,
        route_default: crate::policy::RouteDefault::Tokenize,
        file_readlog: None,
        file_snapshot_max_age_ms: None,
        json_paths: vec![],
        links: vec![],
    };
    let compiled = crate::policy::effective::served_policy(&doc, &snapshot, &Default::default());
    let hidden = ColumnRef {
        schema: "".into(),
        table: "customers".into(),
        column: "hidden".into(),
    };
    assert!(!doc.policy.columns.contains_key(&hidden));
    assert_eq!(
        compiled.columns[&hidden],
        Treatment::Masked { placeholder: None }
    );
    policy
        .columns
        .insert(hidden.clone(), compiled.columns[&hidden].clone());
    *f.svc.ctx.snapshot.write().unwrap() = Arc::new(snapshot);
    *f.svc.ctx.policy.write().unwrap() = Arc::new(policy);
    (f, records)
}

#[tokio::test]
async fn native_index_reads_forward_unary_and_streaming_with_token_mask_and_audit() {
    let (f, records) = indexed_fixture().await;
    let mut req = customer_read(&f).await;
    req.index = "by_country".into();
    req.columns.push("hidden".into());
    req.key_set = Some(KeySet {
        keys: vec![ListValue {
            values: vec![text("US")],
        }],
        ..Default::default()
    });
    req.limit = 2;
    let metadata = ResultSetMetadata {
        row_type: Some(StructType {
            fields: ["email", "hidden"]
                .into_iter()
                .map(|name| struct_type::Field {
                    name: name.into(),
                    r#type: Some(Type {
                        code: TypeCode::String as i32,
                        ..Default::default()
                    }),
                })
                .collect(),
        }),
        ..Default::default()
    };
    let values = vec![text("private@example.com"), text("withheld")];
    *f.fake.json_result.lock().unwrap() = Some(ResultSet {
        metadata: Some(metadata.clone()),
        rows: vec![ListValue {
            values: values.clone(),
        }],
        ..Default::default()
    });
    let unary = f
        .svc
        .read(f.request(req.clone(), "alice"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(unary.rows[0].values[0], f.token());
    assert!(matches!(
        unary.rows[0].values[1].kind,
        Some(prost_types::value::Kind::NullValue(_))
    ));
    *f.fake.parts.lock().unwrap() = Some(vec![PartialResultSet {
        metadata: Some(metadata),
        values,
        ..Default::default()
    }]);
    let parts = f
        .svc
        .streaming_read(f.request(req.clone(), "alice"))
        .await
        .unwrap()
        .into_inner()
        .collect::<Vec<_>>()
        .await;
    let values = parts
        .into_iter()
        .flat_map(|p| p.unwrap().values)
        .collect::<Vec<_>>();
    assert_eq!(values, unary.rows[0].values);
    assert_eq!(*f.fake.reads.lock().unwrap(), [req.clone(), req]);
    let records = records.lock().unwrap();
    assert!(
        records
            .iter()
            .all(|r| matches!(r.outcome, Outcome::Allowed))
    );
    assert!(
        records
            .iter()
            .all(|r| r.statement == "Read table=customers columns=email,hidden")
    );
    assert_eq!(records.iter().map(|r| r.rows).sum::<u64>(), 2);
    assert_eq!(
        records
            .iter()
            .map(|r| r.tokens_released.len())
            .sum::<usize>(),
        2
    );
}

#[tokio::test]
async fn native_index_refusals_are_audited_before_forwarding_and_session_checked_first() {
    let (f, records) = indexed_fixture().await;
    let mut req = customer_read(&f).await;
    req.index = "missing".into();
    for streaming in [false, true] {
        let error = if streaming {
            f.svc
                .streaming_read(f.request(req.clone(), "alice"))
                .await
                .err()
                .unwrap()
        } else {
            f.svc
                .read(f.request(req.clone(), "alice"))
                .await
                .unwrap_err()
        };
        assert_eq!(
            error.message(),
            nunya_status(NyCode::NotAnalysable).message()
        );
    }
    req.index = "by_country".into();
    let mut snapshot = (**f.svc.ctx.snapshot.read().unwrap()).clone();
    snapshot.relations[0].primary_key = vec!["email".into()];
    *f.svc.ctx.snapshot.write().unwrap() = Arc::new(snapshot);
    let error = f
        .svc
        .read(f.request(req.clone(), "alice"))
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        nunya_status(NyCode::NotAnalysable).message()
    );
    req.session = format!("{}/sessions/unowned", f.svc.ctx.database);
    let error = f.svc.read(f.request(req, "alice")).await.unwrap_err();
    assert_eq!(
        error.message(),
        nunya_status(NyCode::TokenNotValid).message()
    );
    assert!(f.fake.reads.lock().unwrap().is_empty());
    let records = records.lock().unwrap();
    assert_eq!(records.len(), 4);
    assert!(
        records
            .iter()
            .all(|r| matches!(r.outcome, Outcome::Refused(_))
                && r.rows == 0
                && r.tokens_released.is_empty())
    );
}

async fn unique_index_fixture() -> (Fixture, Arc<Mutex<Vec<ReadLogRecord>>>) {
    let (f, records) = indexed_fixture().await;
    let mut snapshot = (**f.svc.ctx.snapshot.read().unwrap()).clone();
    snapshot.spanner_indexes[0].name = "by_email".into();
    snapshot.spanner_indexes[0].key_columns = vec!["email".into()];
    snapshot.spanner_indexes[0].enforced_unique = true;
    *f.svc.ctx.snapshot.write().unwrap() = Arc::new(snapshot);
    (f, records)
}

#[tokio::test]
async fn native_unique_index_equality_uses_session_codec_and_output_pipeline() {
    let (f, records) = unique_index_fixture().await;
    let mut req = customer_read(&f).await;
    req.index = "by_email".into();
    req.key_set = Some(KeySet { keys: vec![ListValue { values: vec![f.token()] }], ..Default::default() });
    let result = f.svc.read(f.request(req.clone(), "alice")).await.unwrap().into_inner();
    assert_eq!(result.rows[0].values, [f.token()]);
    let parts = f.svc.streaming_read(f.request(req.clone(), "alice")).await.unwrap().into_inner().collect::<Vec<_>>().await;
    let values = parts.into_iter().flat_map(|part| part.unwrap().values).collect::<Vec<_>>();
    assert_eq!(values, [f.token()]);
    let mut expected = req;
    expected.key_set.as_mut().unwrap().keys[0].values[0] = text("private@example.com");
    assert_eq!(*f.fake.reads.lock().unwrap(), [expected.clone(),expected]);
    let records = records.lock().unwrap();
    assert_eq!(records.len(), 4);
    assert!(records.iter().all(|r| matches!(r.outcome, Outcome::Allowed)
        && r.statement == "Read table=customers columns=email"));
    assert_eq!(records.iter().map(|r| r.rows).sum::<u64>(), 2);
    assert_eq!(records.iter().map(|r| r.tokens_released.len()).sum::<usize>(), 2);
}

#[tokio::test]
async fn native_unique_index_equality_refuses_wrong_context_domain_and_plaintext_before_upstream() {
    let (f, records) = unique_index_fixture().await;
    let mut req = customer_read(&f).await;
    req.index = "by_email".into();
    let policy = f.svc.ctx.policy.read().unwrap().clone();
    let bob = f.svc.authenticate(&f.request((), "bob")).unwrap();
    let alice = f.svc.authenticate(&f.request((), "alice")).unwrap();
    let foreign_context = f.svc.convert(&bob, &policy, &domain(), &ColumnType::Text, &text("private@example.com"), false).unwrap();
    let foreign_domain = f.svc.convert(&alice, &policy, &crate::policy::DomainName("other".into()), &ColumnType::Text, &text("private@example.com"), false).unwrap();
    for value in [foreign_context, foreign_domain, text("private@example.com")] {
        req.key_set = Some(KeySet { keys: vec![ListValue { values: vec![value] }], ..Default::default() });
        assert!(f.svc.read(f.request(req.clone(), "alice")).await.is_err());
        assert!(f.svc.streaming_read(f.request(req.clone(), "alice")).await.is_err());
    }
    assert!(f.fake.reads.lock().unwrap().is_empty());
    let records = records.lock().unwrap();
    assert_eq!(records.len(), 6);
    assert!(records.iter().all(|r| matches!(r.outcome, Outcome::Refused(_)) && r.rows == 0 && r.tokens_released.is_empty()));
}

#[tokio::test]
async fn native_unique_index_equality_rechecks_unique_proof_without_fingerprint_change() {
    let (f, records) = unique_index_fixture().await;
    let mut req = customer_read(&f).await;
    req.index = "by_email".into();
    req.key_set = Some(KeySet { keys: vec![ListValue { values: vec![f.token()] }], ..Default::default() });
    let mut snapshot = (**f.svc.ctx.snapshot.read().unwrap()).clone();
    let fingerprint = snapshot.clone().with_constraints(snapshot.constraints.clone()).fingerprint;
    snapshot.spanner_indexes[0].enforced_unique = false;
    assert_eq!(snapshot.clone().with_constraints(snapshot.constraints.clone()).fingerprint, fingerprint);
    *f.svc.ctx.snapshot.write().unwrap() = Arc::new(snapshot);
    assert!(f.svc.read(f.request(req.clone(), "alice")).await.is_err());
    assert!(f.svc.streaming_read(f.request(req, "alice")).await.is_err());
    assert!(f.fake.reads.lock().unwrap().is_empty());
    assert_eq!(records.lock().unwrap().len(), 2);
}
