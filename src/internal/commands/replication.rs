use std::sync::{atomic::Ordering, Arc};

use tokio::sync::{broadcast, RwLock};

use crate::internal::{
    commands::CommandError, parser::Command, resp::Resp, server::ServerMetadata,
};

pub(super) async fn replconf(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    match command.args.first() {
        Some(sub) => match sub.to_lowercase().as_str() {
            "getack" => _replconf_getack(command, _server_metadata).await,
            "listening-port" => _replconf_listening_port(command, _server_metadata).await,
            "capa" => _replconf_capa(command, _server_metadata).await,
            _ => _replconf(command, _server_metadata).await,
        },
        None => _replconf(command, _server_metadata).await,
    }
}

async fn _replconf(
    _command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    Ok(Resp::simple("OK"))
}

async fn _replconf_capa(
    command: &Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    // TODO: define capa functionality.
    _replconf(command, server_metadata).await
}

async fn _replconf_listening_port(
    command: &Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    // TODO: define listening port functionality.
    _replconf(command, server_metadata).await
}

async fn _replconf_getack(
    _command: &Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let metadata = server_metadata.read().await;
    let repl_offset = metadata.master_repl_offset.load(Ordering::SeqCst);
    let offset = repl_offset.to_string();
    Ok(Resp::Array(
        vec!["REPLCONF", "ACK", &offset]
            .into_iter()
            .map(Resp::bulk)
            .collect(),
    ))
}

pub(crate) async fn _sync_replicas(raw_command: &str, sender: &broadcast::Sender<Arc<Vec<u8>>>) {
    if sender.receiver_count() > 0 {
        let v = Arc::new(raw_command.to_string().into_bytes());
        let _ = sender.send(v);
    }
}

pub(super) async fn wait(
    command: &Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let metadata = server_metadata.read().await;
    let num_replicas: usize = command
        .args
        .first()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let ms_timeout: u64 = command
        .args
        .get(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let target = metadata.master_repl_offset.load(Ordering::SeqCst);

    if target == 0 {
        Ok(Resp::from(metadata.broadcast.receiver_count()))
    } else {
        // Broadcast REPLCONF GETACK * to all replicas
        let getack_cmd = Resp::Array(
            vec!["REPLCONF", "GETACK", "*"]
                .into_iter()
                .map(Resp::bulk)
                .collect(),
        )
        .encode();
        _sync_replicas(&getack_cmd, &metadata.broadcast).await;

        // Wait for responses with timeout
        let timeout = tokio::time::sleep(tokio::time::Duration::from_millis(ms_timeout));
        tokio::pin!(timeout);

        let count = loop {
            let c = metadata
                .replica_offsets
                .iter()
                .filter(|o| o.load(Ordering::SeqCst) >= target)
                .count();
            if c >= num_replicas {
                break c;
            }

            tokio::select! {
                _ = metadata.ack_notify.notified() => continue,
                _ = &mut timeout => break c,
            }
        };
        Ok(Resp::from(count))
    }
}
