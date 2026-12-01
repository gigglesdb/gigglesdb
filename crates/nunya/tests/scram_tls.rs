//! Opt-in libpq TLS fallback regression, using a disposable synthetic PostgreSQL database.
//! Seed NUNYA_TEST_PG with `CREATE TABLE scram_fixture(id integer PRIMARY KEY);`
//! and `INSERT INTO scram_fixture VALUES (1);` before running this ignored test.
use super::common::{ServeHarness, ServeResult};
use nunya::state::model::Mode;
use std::process::Command;

#[tokio::test]
#[ignore = "requires NUNYA_TEST_PG synthetic database and NUNYA_TEST_PYTHON with psycopg 3"]
async fn libpq_prefer_disable_require() -> ServeResult<()> {
    let url = std::env::var("NUNYA_TEST_PG")?;
    let python = std::env::var("NUNYA_TEST_PYTHON")?;
    let mut h = ServeHarness::new(
        "[readlog]\nsink='file'\npath='read.log'\n",
        Some(&url),
        None,
        None,
        "",
    )?;
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    std::fs::write(h.dir().join("server.crt"), cert.pem())?;
    std::fs::write(h.dir().join("server.key"), key_pair.serialize_pem())?;
    let path = h.dir().join("nunya.toml");
    let mut config: toml::Value = toml::from_str(&std::fs::read_to_string(&path)?)?;
    config
        .as_table_mut()
        .ok_or("expected config table")?
        .insert(
            "tls".into(),
            toml::Value::Table(toml::Table::from_iter([
                ("cert_file".into(), "server.crt".into()),
                ("key_file".into(), "server.key".into()),
            ])),
        );
    config["allow_plaintext"] = false.into();
    std::fs::write(path, toml::to_string(&config)?)?;
    h.start().await?;
    let (session, secret, _) = h
        .acquire_session("scram-agent", "postgres", Mode::ReadOnly)
        .await?;
    let script = r#"
import base64
import hashlib
import hmac
import os
import socket
import ssl
import struct
import psycopg
base = dict(host='localhost', port=os.environ['PGPORT'], dbname='app',
            user=os.environ['PGUSER'], password=os.environ['PGPASSWORD'],
            sslmode='verify-full', sslrootcert=os.environ['PGSSLROOTCERT'],
            connect_timeout=5, autocommit=True)
print(f'psycopg={psycopg.__version__} libpq={psycopg.pq.version()}')
for mode in (None, 'prefer', 'disable'):
    with psycopg.connect(**base, **({} if mode is None else dict(channel_binding=mode))) as conn:
        assert conn.pgconn.ssl_in_use
        assert conn.execute('SELECT id FROM scram_fixture').fetchall() == [(1,)]
    print(f'PASS TLS channel_binding={mode or "default"}')
try:
    psycopg.connect(**base, channel_binding='require')
except psycopg.OperationalError as exc:
    assert 'channel binding' in str(exc).lower()
    assert 'NY010' not in str(exc)
    print('PASS TLS channel_binding=require refused: server offers no binding')
else:
    raise AssertionError('required binding falsely accepted')
for field, value in (('password', 'wrong-synthetic-password'), ('user', 'session:' + '0' * 32)):
    invalid = dict(base, **{field: value})
    try:
        psycopg.connect(**invalid, channel_binding='prefer')
    except psycopg.OperationalError as exc:
        # libpq drops connection-refusal SQLSTATEs but retains the fixed message.
        assert exc.sqlstate == 'NY003' or (exc.sqlstate is None and
               'token not valid in this session' in str(exc))
        print(f'PASS TLS bad {field} refused with NY003 fixed message')
    else:
        raise AssertionError('invalid credential accepted')
with psycopg.connect(**base, channel_binding='prefer') as conn:
    assert conn.pgconn.ssl_in_use
    assert conn.execute('SELECT id FROM scram_fixture').fetchall() == [(1,)]
print('PASS TLS valid authentication after refusals')

def exact(sock, length):
    data = b''
    while len(data) < length:
        part = sock.recv(length - len(data))
        assert part, 'unexpected EOF'
        data += part
    return data

def message(sock):
    tag = exact(sock, 1)
    length = struct.unpack('!I', exact(sock, 4))[0]
    assert 4 <= length <= 16384
    return tag, exact(sock, length - 4)

def password(sock, payload):
    sock.sendall(b'p' + struct.pack('!I', len(payload) + 4) + payload)

def raw_refusal(header, fault):
    with socket.create_connection(('127.0.0.1', int(base['port'])), timeout=5) as tcp:
        tcp.sendall(struct.pack('!II', 8, 80877103))
        assert exact(tcp, 1) == b'S'
        ctx = ssl.create_default_context(cafile=base['sslrootcert'])
        with ctx.wrap_socket(tcp, server_hostname='localhost') as sock:
            startup = b'user\0' + base['user'].encode() + b'\0database\0app\0\0'
            sock.sendall(struct.pack('!II', len(startup) + 8, 196608) + startup)
            tag, data = message(sock)
            assert tag == b'R' and data == struct.pack('!I', 10) + b'SCRAM-SHA-256\0\0'
            bare = b'n=user,r=synthetic-client-nonce'
            initial = header + bare
            password(sock, b'SCRAM-SHA-256\0' + struct.pack('!I', len(initial)) + initial)
            tag, data = message(sock)
            if fault == 'binding-required':
                expected = b'CNY010'
            else:
                assert tag == b'R' and data[:4] == struct.pack('!I', 11)
                first = data[4:]
                fields = dict(part.split(b'=', 1) for part in first.split(b','))
                nonce = fields[b'r'] if fault != 'nonce' else b'wrong-nonce'
                final_header = header if fault != 'header' else (b'n,,' if header == b'y,,' else b'y,,')
                without = b'c=' + base64.b64encode(final_header) + b',r=' + nonce
                auth = bare + b',' + first + b',' + without
                salted = hashlib.pbkdf2_hmac('sha256', base['password'].encode(),
                                            base64.b64decode(fields[b's']), int(fields[b'i']))
                key = hmac.digest(salted, b'Client Key', 'sha256')
                signature = hmac.digest(hashlib.sha256(key).digest(), auth, 'sha256')
                proof = bytes(a ^ b for a, b in zip(key, signature))
                if fault == 'proof':
                    proof = bytes([proof[0] ^ 1]) + proof[1:]
                password(sock, without + b',p=' + base64.b64encode(proof))
                tag, data = message(sock)
                expected = b'CNY003'
            assert tag == b'E' and expected in data.split(b'\0')
            assert sock.recv(1) == b'', 'failed authentication left connection open'
    print(f'PASS TLS raw {header.decode()} {fault} refused and connection closed')

for header, fault in ((b'y,,', 'nonce'), (b'y,,', 'proof'), (b'y,,', 'header'),
                      (b'n,,', 'header'), (b'p=tls-server-end-point,,', 'binding-required')):
    raw_refusal(header, fault)
print('SUMMARY pass=12 fail=0')
"#;
    let output = Command::new(python)
        .args(["-I", "-c", script])
        .env("PGPORT", h.pg_port().to_string())
        .env("PGUSER", format!("session:{}", session.id))
        .env("PGPASSWORD", &secret.secret)
        .env("PGSSLROOTCERT", h.dir().join("server.crt"))
        .env_remove("PGCHANNELBINDING")
        .env_remove("PGSERVICE")
        .env_remove("PGSERVICEFILE")
        .output()?;
    eprint!("{}", String::from_utf8_lossy(&output.stdout));
    if !output.status.success() {
        let diagnostic = String::from_utf8_lossy(&output.stderr)
            .replace(secret.secret.as_str(), "[REDACTED]")
            .replace(&session.id, "[REDACTED]");
        eprint!("{diagnostic}");
    }
    assert!(
        output.status.success(),
        "libpq TLS checks failed (see last PASS above)"
    );
    Ok(())
}
