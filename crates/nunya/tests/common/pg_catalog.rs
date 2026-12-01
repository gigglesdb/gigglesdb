//! Synthetic PostgreSQL-wire catalog upstream, not a live PGAdapter emulator.
use super::ServeResult;
use bytes::BytesMut;
use nunya::pgwire::codec::{self, Backend, FieldDescription, Frontend};
use std::collections::HashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Text result metadata and rows, or a PostgreSQL error code on execution.
pub struct Reply {
    pub names: Vec<String>,
    pub rows: Result<Vec<Vec<Option<String>>>, &'static str>,
}

fn description(names: &[String]) -> Backend {
    Backend::RowDescription(
        names
            .iter()
            .map(|name| FieldDescription {
                name: name.clone(),
                table_oid: 0,
                column_attr: 0,
                type_oid: 25,
                type_size: -1,
                type_modifier: -1,
                format: 0,
            })
            .collect(),
    )
}

/// Accept one real tokio-postgres connection and serve its extended queries.
/// The callback sees the actual SQL sent by the public catalog loader.
pub async fn spawn(
    reply: impl Fn(&str, bool) -> Reply + Send + 'static,
) -> ServeResult<(
    tokio_postgres::Config,
    tokio::task::JoinHandle<ServeResult<()>>,
)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut config = tokio_postgres::Config::new();
    config
        .host("127.0.0.1")
        .port(listener.local_addr()?.port())
        .user("synthetic")
        .dbname("fixture");
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let mut input = BytesMut::new();
        loop {
            if codec::decode_startup(&mut input)?.is_some() {
                break;
            }
            if socket.read_buf(&mut input).await? == 0 {
                return Err("missing startup".into());
            }
        }
        let mut output = BytesMut::new();
        for message in [Backend::AuthenticationOk, Backend::ReadyForQuery(b'I')] {
            codec::encode_backend(&message, &mut output);
        }
        socket.write_all(&output).await?;
        let mut statements = HashMap::<String, (String, Vec<u32>)>::new();
        let mut portals = HashMap::<String, String>::new();
        loop {
            let message = loop {
                if let Some(message) = codec::decode_frontend(&mut input)? {
                    break message;
                }
                if socket.read_buf(&mut input).await? == 0 {
                    return Ok(());
                }
            };
            let messages = match message {
                Frontend::Parse {
                    name,
                    query,
                    param_types,
                } => {
                    // The loader's only parameter is the selected schema text[].
                    let params = if query.contains("$1") {
                        vec![1009]
                    } else {
                        vec![]
                    };
                    assert!(param_types.is_empty() || param_types == params);
                    statements.insert(name, (query, params));
                    vec![Backend::ParseComplete]
                }
                Frontend::Describe { kind: b'S', name } => {
                    let (sql, params) = &statements[&name];
                    vec![
                        Backend::ParameterDescription(params.clone()),
                        description(&reply(sql, false).names),
                    ]
                }
                Frontend::Bind {
                    portal, statement, ..
                } => {
                    portals.insert(portal, statement);
                    vec![Backend::BindComplete]
                }
                Frontend::Execute { portal, .. } => {
                    let (sql, _) = &statements[&portals[&portal]];
                    match reply(sql, true).rows {
                        Ok(rows) => {
                            let count = rows.len();
                            let mut messages: Vec<_> = rows
                                .into_iter()
                                .map(|row| {
                                    Backend::DataRow(
                                        row.into_iter()
                                            .map(|cell| cell.map(String::into_bytes))
                                            .collect(),
                                    )
                                })
                                .collect();
                            messages.push(Backend::CommandComplete(
                                if sql == "SHOW DATABASE DDL" {
                                    "SHOW".into()
                                } else {
                                    format!("SELECT {count}")
                                },
                            ));
                            messages
                        }
                        Err(code) => vec![Backend::ErrorResponse(vec![
                            (b'S', "ERROR".into()),
                            (b'C', code.into()),
                            (b'M', "synthetic catalog refusal".into()),
                        ])],
                    }
                }
                Frontend::Close { .. } => vec![Backend::CloseComplete],
                Frontend::Sync => vec![Backend::ReadyForQuery(b'I')],
                Frontend::Flush => vec![],
                Frontend::Terminate => return Ok(()),
                _ => return Err("unexpected synthetic frontend message".into()),
            };
            output.clear();
            for message in messages {
                codec::encode_backend(&message, &mut output);
            }
            socket.write_all(&output).await?;
        }
    });
    Ok((config, task))
}
