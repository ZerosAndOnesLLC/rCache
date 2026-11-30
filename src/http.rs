use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::command::CommandContext;
use crate::protocol::RespValue;
use crate::server::SharedState;

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

pub async fn run_http_server(state: Arc<SharedState>, port: u16) -> Result<(), BoxError> {
    let addr = format!("{}:{}", state.config.bind, port);
    let listener = TcpListener::bind(&addr).await?;
    tracing::info!("HTTP API listening on {}", addr);

    loop {
        let (stream, _addr) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let state = Arc::clone(&state);

        tokio::spawn(async move {
            let state = state;
            let svc = service_fn(move |req: Request<Incoming>| {
                let state = Arc::clone(&state);
                async move {
                    Ok::<_, hyper::Error>(handle_request(req, state).await.unwrap_or_else(|e| {
                        let body = serde_json::to_vec(&json!({"error": e.to_string()}))
                            .unwrap_or_default();
                        Response::builder()
                            .status(StatusCode::INTERNAL_SERVER_ERROR)
                            .header("Content-Type", "application/json")
                            .body(Full::new(Bytes::from(body)))
                            .unwrap()
                    }))
                }
            });

            // Bound how long a client may take to send request headers, so a
            // slow-loris client cannot hold a connection open indefinitely.
            let mut builder = http1::Builder::new();
            builder
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(std::time::Duration::from_secs(15));
            if let Err(e) = builder.serve_connection(io, svc).await {
                tracing::debug!("HTTP connection error: {}", e);
            }
        });
    }
}

async fn handle_request(
    req: Request<Incoming>,
    state: Arc<SharedState>,
) -> Result<Response<Full<Bytes>>, BoxError> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    // /health is the only unauthenticated endpoint (liveness probe).
    let user = if method == Method::GET && path == "/health" {
        "default".to_string()
    } else {
        match check_auth(&req).await {
            Ok(u) => u,
            Err(resp) => return Ok(*resp),
        }
    };

    match (method, path.as_str()) {
        (Method::GET, "/health") => handle_health(&state),
        (Method::GET, "/info") => handle_info(&state).await,
        (Method::GET, "/metrics") => handle_metrics(&state).await,
        (Method::POST, "/api/v1/command") => match collect_limited(req).await {
            Ok(body) => handle_command(&state, &user, &body).await,
            Err(resp) => Ok(*resp),
        },
        (Method::GET, p) if p.starts_with("/api/v1/") => {
            let key = &p["/api/v1/".len()..];
            handle_get_key(&state, &user, key).await
        }
        (Method::PUT, p) if p.starts_with("/api/v1/") => {
            let key = p["/api/v1/".len()..].to_string();
            match collect_limited(req).await {
                Ok(body) => handle_put_key(&state, &user, &key, &body).await,
                Err(resp) => Ok(*resp),
            }
        }
        (Method::DELETE, p) if p.starts_with("/api/v1/") => {
            let key = &p["/api/v1/".len()..];
            handle_delete_key(&state, &user, key).await
        }
        _ => json_response(StatusCode::NOT_FOUND, &json!({"error": "not found"})),
    }
}

/// 403 response for an authenticated user lacking permission for a command/key.
fn forbidden_response(msg: &str) -> Result<Response<Full<Bytes>>, BoxError> {
    json_response(StatusCode::FORBIDDEN, &json!({"error": msg}))
}

/// Validate request authentication. Returns `None` if the request is authorized,
/// `Some(401-response)` otherwise.
///
/// Accepted credentials (any one):
///   * `Authorization: Bearer <password>` matching `requirepass`
///   * `Authorization: Bearer <password>` matching any ACL user's hashed password
///
/// If no `requirepass` is set AND every ACL user is `no_pass` or has no passwords
/// configured, the API is open (matching Redis no-auth behavior).
async fn check_auth(req: &Request<Incoming>) -> Result<String, Box<Response<Full<Bytes>>>> {
    use crate::command::acl;

    let requirepass = crate::runtime_config::get().requirepass();
    let has_requirepass = requirepass.is_some();
    let has_acl_password = acl::any_password_required();

    // Open (no auth configured): act as the unrestricted default user.
    if !has_requirepass && !has_acl_password {
        return Ok("default".to_string());
    }

    let token = req
        .headers()
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(|s| s.to_string());

    let token = match token {
        Some(t) => t,
        None => return Err(Box::new(unauthorized_response())),
    };

    if let Some(ref req_pass) = requirepass
        && crate::command::acl::verify_secret(&token, req_pass)
    {
        return Ok("default".to_string());
    }

    match acl::http_authenticate(&token) {
        Some(user) => Ok(user),
        None => {
            // Fixed delay on a bad credential to slow brute-force attempts. The
            // HTTP path is stateless per request, so this is a per-attempt cost
            // rather than a per-connection backoff.
            tokio::time::sleep(std::time::Duration::from_millis(AUTH_FAIL_DELAY_MS)).await;
            Err(Box::new(unauthorized_response()))
        }
    }
}

/// Maximum request-body size accepted by the HTTP API (64 MB). Bounds
/// memory used before a handler runs, preventing a body-flood DoS.
const MAX_HTTP_BODY: usize = 64 * 1024 * 1024;
/// Delay applied after a failed HTTP auth attempt to slow brute force.
const AUTH_FAIL_DELAY_MS: u64 = 250;

/// Collect a request body, rejecting anything larger than `MAX_HTTP_BODY`.
async fn collect_limited(req: Request<Incoming>) -> Result<Bytes, Box<Response<Full<Bytes>>>> {
    use http_body_util::Limited;
    let limited = Limited::new(req.into_body(), MAX_HTTP_BODY);
    match limited.collect().await {
        Ok(collected) => Ok(collected.to_bytes()),
        Err(_) => Err(Box::new(payload_too_large_response())),
    }
}

fn payload_too_large_response() -> Response<Full<Bytes>> {
    let body = serde_json::to_vec(&json!({"error": "payload too large"})).unwrap_or_default();
    Response::builder()
        .status(StatusCode::PAYLOAD_TOO_LARGE)
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(body)))
        .expect("static response builder")
}

fn unauthorized_response() -> Response<Full<Bytes>> {
    let body = serde_json::to_vec(&json!({"error": "unauthorized"})).unwrap_or_default();
    Response::builder()
        .status(StatusCode::UNAUTHORIZED)
        .header("Content-Type", "application/json")
        .header("WWW-Authenticate", "Bearer")
        .body(Full::new(Bytes::from(body)))
        .expect("static response builder")
}

fn handle_health(state: &SharedState) -> Result<Response<Full<Bytes>>, BoxError> {
    let uptime = state.start_time.elapsed().as_secs();
    json_response(
        StatusCode::OK,
        &json!({
            "status": "ok",
            "uptime_secs": uptime,
        }),
    )
}

async fn handle_info(state: &SharedState) -> Result<Response<Full<Bytes>>, BoxError> {
    let uptime = state.start_time.elapsed();
    let store = state.store.lock().await;

    let mut keyspace = serde_json::Map::new();
    for i in 0..store.db_count() {
        let db = store.db(i);
        let keys = db.len();
        let expires = db.expires_len();
        if keys > 0 {
            keyspace.insert(
                format!("db{}", i),
                json!({"keys": keys, "expires": expires}),
            );
        }
    }

    let used_memory = store.total_used_memory();
    drop(store);

    let info = json!({
        "server": {
            "redis_version": "7.2.0",
            "rcache_version": env!("CARGO_PKG_VERSION"),
            "redis_mode": "standalone",
            "os": std::env::consts::OS,
            "uptime_in_seconds": uptime.as_secs(),
            "uptime_in_days": uptime.as_secs() / 86400,
        },
        "clients": {
            "connected_clients": state.connected_clients.load(Ordering::Relaxed),
        },
        "memory": {
            "used_memory": used_memory,
        },
        "stats": {
            "total_connections_received": state.connections_total.load(Ordering::Relaxed),
            "total_commands_processed": state.commands_processed.load(Ordering::Relaxed),
            "keyspace_hits": state.keyspace_hits.load(Ordering::Relaxed),
            "keyspace_misses": state.keyspace_misses.load(Ordering::Relaxed),
        },
        "replication": {
            "role": "master",
            "connected_slaves": 0,
        },
        "keyspace": keyspace,
    });

    json_response(StatusCode::OK, &info)
}

async fn handle_metrics(state: &SharedState) -> Result<Response<Full<Bytes>>, BoxError> {
    let uptime = state.start_time.elapsed().as_secs();
    let store = state.store.lock().await;
    let used_memory = store.total_used_memory();

    let mut keyspace_lines = String::new();
    for i in 0..store.db_count() {
        let db = store.db(i);
        let keys = db.len();
        if keys > 0 {
            keyspace_lines.push_str(&format!("rcache_keys_total{{db=\"{}\"}} {}\n", i, keys));
        }
    }
    drop(store);

    let commands_processed = state.commands_processed.load(Ordering::Relaxed);
    let connected_clients = state.connected_clients.load(Ordering::Relaxed);
    let keyspace_hits = state.keyspace_hits.load(Ordering::Relaxed);
    let keyspace_misses = state.keyspace_misses.load(Ordering::Relaxed);
    let connections_total = state.connections_total.load(Ordering::Relaxed);

    let body = format!(
        "# HELP rcache_commands_total Total commands processed\n\
         # TYPE rcache_commands_total counter\n\
         rcache_commands_total {commands_processed}\n\
         # HELP rcache_connected_clients Number of connected clients\n\
         # TYPE rcache_connected_clients gauge\n\
         rcache_connected_clients {connected_clients}\n\
         # HELP rcache_used_memory_bytes Memory used by the store in bytes\n\
         # TYPE rcache_used_memory_bytes gauge\n\
         rcache_used_memory_bytes {used_memory}\n\
         # HELP rcache_keyspace_hits_total Successful key lookups\n\
         # TYPE rcache_keyspace_hits_total counter\n\
         rcache_keyspace_hits_total {keyspace_hits}\n\
         # HELP rcache_keyspace_misses_total Failed key lookups\n\
         # TYPE rcache_keyspace_misses_total counter\n\
         rcache_keyspace_misses_total {keyspace_misses}\n\
         # HELP rcache_connections_total Total connections accepted\n\
         # TYPE rcache_connections_total counter\n\
         rcache_connections_total {connections_total}\n\
         # HELP rcache_uptime_seconds Server uptime in seconds\n\
         # TYPE rcache_uptime_seconds gauge\n\
         rcache_uptime_seconds {uptime}\n\
         # HELP rcache_keys_total Number of keys per database\n\
         # TYPE rcache_keys_total gauge\n\
         {keyspace_lines}",
    );

    let response = Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        .body(Full::new(Bytes::from(body)))?;
    Ok(response)
}

async fn handle_get_key(
    state: &SharedState,
    user: &str,
    key: &str,
) -> Result<Response<Full<Bytes>>, BoxError> {
    use crate::command::acl;
    if !acl::is_command_allowed(user, "GET") {
        return forbidden_response("this user has no permissions to run the 'get' command");
    }
    if !acl::is_key_allowed(user, key) {
        return forbidden_response(
            "this user has no permissions to access one of the keys used as arguments",
        );
    }
    let key_bytes = Bytes::from(key.to_string());
    let mut store = state.store.lock().await;
    let db = store.db_mut(0);

    let ttl = db.ttl_ms(&key_bytes).unwrap_or(-2);

    match db.get(&key_bytes) {
        Some(obj) => {
            state.keyspace_hits.fetch_add(1, Ordering::Relaxed);
            let type_name = obj.type_name().to_string();
            let value = resp_object_to_json(obj);
            drop(store);

            json_response(
                StatusCode::OK,
                &json!({
                    "value": value,
                    "type": type_name,
                    "ttl": ttl,
                }),
            )
        }
        None => {
            state.keyspace_misses.fetch_add(1, Ordering::Relaxed);
            drop(store);
            json_response(StatusCode::NOT_FOUND, &json!({"error": "key not found"}))
        }
    }
}

async fn handle_put_key(
    state: &SharedState,
    user: &str,
    key: &str,
    body: &[u8],
) -> Result<Response<Full<Bytes>>, BoxError> {
    use crate::command::acl;
    if !acl::is_command_allowed(user, "SET") {
        return forbidden_response("this user has no permissions to run the 'set' command");
    }
    if !acl::is_key_allowed(user, key) {
        return forbidden_response(
            "this user has no permissions to access one of the keys used as arguments",
        );
    }
    let key_bytes = Bytes::from(key.to_string());
    let value = Bytes::from(body.to_vec());
    let mut store = state.store.lock().await;
    let db = store.db_mut(0);
    db.set(
        key_bytes.clone(),
        crate::storage::RedisObject::String(value.clone()),
    );
    db.notify(crate::notification::STRING, "set", &key_bytes);
    crate::notification::flush(state, &mut store).await;
    crate::server::tracking::process(state, &mut store, None);
    if state.aof_active {
        let args = [Bytes::from_static(b"SET"), key_bytes, value];
        let entries =
            crate::server::aof_log::command_entries(&mut store, 0, "SET", &args, &RespValue::ok());
        crate::server::aof_log::append(state, &entries, false).await;
    }
    drop(store);

    json_response(StatusCode::OK, &json!({"status": "OK"}))
}

async fn handle_delete_key(
    state: &SharedState,
    user: &str,
    key: &str,
) -> Result<Response<Full<Bytes>>, BoxError> {
    use crate::command::acl;
    if !acl::is_command_allowed(user, "DEL") {
        return forbidden_response("this user has no permissions to run the 'del' command");
    }
    if !acl::is_key_allowed(user, key) {
        return forbidden_response(
            "this user has no permissions to access one of the keys used as arguments",
        );
    }
    let key_bytes = Bytes::from(key.to_string());
    let mut store = state.store.lock().await;
    let db = store.db_mut(0);
    let deleted = if db.remove(&key_bytes).is_some() {
        db.notify(crate::notification::GENERIC, "del", &key_bytes);
        1
    } else {
        0
    };
    crate::notification::flush(state, &mut store).await;
    crate::server::tracking::process(state, &mut store, None);
    if state.aof_active {
        let args = [Bytes::from_static(b"DEL"), key_bytes];
        let result = RespValue::integer(deleted);
        let entries = crate::server::aof_log::command_entries(&mut store, 0, "DEL", &args, &result);
        crate::server::aof_log::append(state, &entries, false).await;
    }
    drop(store);

    json_response(StatusCode::OK, &json!({"deleted": deleted}))
}

async fn handle_command(
    state: &SharedState,
    user: &str,
    body: &[u8],
) -> Result<Response<Full<Bytes>>, BoxError> {
    let parsed: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": format!("invalid JSON: {}", e)}),
            );
        }
    };

    let cmd_array = match parsed.get("command").and_then(|v| v.as_array()) {
        Some(arr) => arr,
        None => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "expected {\"command\": [\"CMD\", \"arg1\", ...]}"}),
            );
        }
    };

    let args: Vec<Bytes> = cmd_array
        .iter()
        .map(|v| {
            let s = match v.as_str() {
                Some(s) => s.to_string(),
                None => v.to_string(),
            };
            Bytes::from(s)
        })
        .collect();

    if args.is_empty() {
        return json_response(StatusCode::BAD_REQUEST, &json!({"error": "empty command"}));
    }

    let cmd_name = String::from_utf8_lossy(&args[0]).to_uppercase();

    // Enforce the same ACL command/key gating the RESP path applies, so the
    // HTTP command endpoint cannot bypass a user's restrictions.
    {
        use crate::command::acl;
        if !acl::is_command_allowed(user, &cmd_name) {
            return forbidden_response(&format!(
                "this user has no permissions to run the '{}' command",
                cmd_name.to_lowercase()
            ));
        }
        if !acl::user_has_all_keys(user) {
            for key in acl::command_keys(&cmd_name, &args) {
                let key_str = String::from_utf8_lossy(key);
                if !acl::is_key_allowed(user, &key_str) {
                    return forbidden_response(
                        "this user has no permissions to access one of the keys used as arguments",
                    );
                }
            }
        }
    }

    let aof_args = state.aof_active.then(|| args.clone());
    let mut store = state.store.lock().await;
    crate::command::acl::set_current_user(user);
    let mut ctx = CommandContext {
        store: &mut store,
        db_index: 0,
        args,
        start_time: state.start_time,
    };
    let result = state.registry.execute(&mut ctx);
    crate::server::blocking::signal_ready(state, &mut store);
    crate::notification::flush(state, &mut store).await;
    crate::server::tracking::process(state, &mut store, None);
    if let Some(aof_args) = aof_args {
        let entries =
            crate::server::aof_log::command_entries(&mut store, 0, &cmd_name, &aof_args, &result);
        crate::server::aof_log::append(state, &entries, false).await;
    }
    drop(store);
    state.commands_processed.fetch_add(1, Ordering::Relaxed);

    let json_result = resp_value_to_json(&result);
    json_response(StatusCode::OK, &json!({"result": json_result}))
}

fn resp_object_to_json(obj: &crate::storage::RedisObject) -> Value {
    use crate::storage::RedisObject;
    match obj {
        RedisObject::String(b) => Value::String(String::from_utf8_lossy(b).to_string()),
        RedisObject::List(l) => Value::Array(
            l.iter()
                .map(|v| Value::String(String::from_utf8_lossy(v).to_string()))
                .collect(),
        ),
        RedisObject::Set(s) => Value::Array(
            s.iter()
                .map(|v| Value::String(String::from_utf8_lossy(v).to_string()))
                .collect(),
        ),
        RedisObject::Hash(h) => {
            let map: serde_json::Map<String, Value> = h
                .iter()
                .map(|(k, v)| {
                    (
                        String::from_utf8_lossy(k).to_string(),
                        Value::String(String::from_utf8_lossy(v).to_string()),
                    )
                })
                .collect();
            Value::Object(map)
        }
        RedisObject::SortedSet(z) => {
            let members: Vec<Value> = z
                .scores
                .iter()
                .map(|k| {
                    json!({
                        "member": String::from_utf8_lossy(&k.member).to_string(),
                        "score": k.score,
                    })
                })
                .collect();
            Value::Array(members)
        }
        RedisObject::Stream(s) => {
            json!({
                "length": s.entries.len(),
                "last_id": s.last_id.to_string(),
            })
        }
        RedisObject::Json(v) => v.clone(),
    }
}

fn resp_value_to_json(value: &RespValue) -> Value {
    match value {
        RespValue::SimpleString(s) => Value::String(s.clone()),
        RespValue::Error(s) => json!({"error": s}),
        RespValue::Integer(n) => json!(n),
        RespValue::BulkString(b) => Value::String(String::from_utf8_lossy(b).to_string()),
        RespValue::Array(items) => Value::Array(items.iter().map(resp_value_to_json).collect()),
        RespValue::Null => Value::Null,
        RespValue::NullArray => Value::Null,
        // RESP3 types
        RespValue::Double(d) => json!(d),
        RespValue::Boolean(b) => json!(b),
        RespValue::BlobError(b) => json!({"error": String::from_utf8_lossy(b).to_string()}),
        RespValue::VerbatimString(b) => Value::String(String::from_utf8_lossy(b).to_string()),
        RespValue::BigNumber(s) => Value::String(s.clone()),
        RespValue::Map(entries) => {
            let mut map = serde_json::Map::new();
            for (k, v) in entries {
                let key = match k {
                    RespValue::SimpleString(s) => s.clone(),
                    RespValue::BulkString(b) => String::from_utf8_lossy(b).to_string(),
                    other => other.to_string_lossy(),
                };
                map.insert(key, resp_value_to_json(v));
            }
            Value::Object(map)
        }
        RespValue::RespSet(items) => Value::Array(items.iter().map(resp_value_to_json).collect()),
        RespValue::Push(items) => Value::Array(items.iter().map(resp_value_to_json).collect()),
        RespValue::Resp3Null => Value::Null,
    }
}

fn json_response(status: StatusCode, body: &Value) -> Result<Response<Full<Bytes>>, BoxError> {
    let json_bytes = serde_json::to_vec(body)?;
    let response = Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(json_bytes)))?;
    Ok(response)
}
