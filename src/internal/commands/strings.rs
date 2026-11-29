use std::sync::{atomic::Ordering, Arc};

use tokio::sync::RwLock;

use crate::internal::{
    commands::{replication::_sync_replicas, CommandError},
    parser::Command,
    resp::Resp,
    server::{ServerMetadata, ServerRole},
    storage::{with_storage, DBEntry},
};

pub(super) async fn ping(
    _command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    Ok(Resp::simple("PONG"))
}

pub(super) async fn echo(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let echo_arg = command.arg(0).unwrap_or("");
    Ok(Resp::bulk(echo_arg))
}

pub(super) async fn set(
    command: &Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let metadata = server_metadata.read().await;
    let args = &command.args;
    let key = command.arg(0)?;
    let value = command.arg(1)?;
    let mut db_entry = DBEntry::from_string(value);
    if command.arg(2).unwrap_or("").to_lowercase() == "px" {
        let _ = db_entry.set_ttl(args.get(3));
    }
    set_inner(key, db_entry);
    let command_size = command.raw_cmd.len() as u64;
    _sync_replicas(&command.raw_cmd, &metadata.broadcast).await;

    if metadata.role == ServerRole::Primary {
        metadata
            .master_repl_offset
            .fetch_add(command_size, Ordering::SeqCst);
    }
    Ok(Resp::simple("OK"))
}

fn set_inner(key: &str, db_entry: DBEntry) {
    with_storage(|storage| {
        storage.insert(key.to_string(), db_entry);
    })
}

pub(super) async fn get(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    Ok(get_inner(key))
}

fn get_inner(key: &str) -> Resp {
    with_storage(|storage| match storage.get(key) {
        Some(val) => super::format_result(val),
        None => Resp::NullBulk,
    })
}

pub(super) async fn type_fn(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    Ok(type_fn_inner(key))
}

fn type_fn_inner(key: &str) -> Resp {
    with_storage(
        |storage| match storage.get(key).and_then(|e| e.value().ok()) {
            Some(res) => Resp::simple(res.type_name()),
            None => Resp::simple("none"),
        },
    )
}

pub(super) async fn keys(
    _command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    Ok(with_storage(|storage| {
        Resp::Array(storage.keys().map(Resp::bulk).collect())
    }))
}

pub(super) async fn incr(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    incr_inner(key).map(Resp::Integer)
}

fn incr_inner(key: &str) -> Result<i64, CommandError> {
    with_storage(|storage| {
        let entry = storage
            .entry(key.to_string())
            .or_insert_with(|| DBEntry::from_string("0"));
        let value = entry.value_mut()?.as_string_mut()?;
        let new_value = value
            .parse::<i64>()
            .map_err(|_| super::_not_an_integer())?
            .checked_add(1)
            .ok_or_else(|| {
                CommandError::InvalidArgument("increment or decrement would overflow".to_string())
            })?;
        *value = new_value.to_string();
        Ok(new_value)
    })
}
