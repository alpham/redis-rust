mod admin;
mod lists;
mod pubsub;
mod replication;
mod streams;
mod strings;

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{atomic::Ordering, Arc, LazyLock},
};

use crate::internal::{
    commands::{admin::*, lists::*, pubsub::*, replication::*, streams::*, strings::*},
    parser::Command,
    resp::Resp,
    server::ServerMetadata,
    storage::DBEntry,
};
use thiserror::Error;
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::RwLock};

#[derive(Debug, Error)]
pub enum CommandError {
    #[error("ERR unknown command '{0}'")]
    CommandNotFound(String),
    #[error("ERR {0}")]
    InvalidArgument(String),
    #[error("ERR {0}")]
    InvalidCommand(String),
    #[error("ERR {0}")]
    StorageError(String),
    #[error("WRONGTYPE {0}")]
    WrongType(String),
}

impl CommandError {
    fn as_resp(&self) -> Resp {
        Resp::error(self.to_string())
    }
}

pub type CommandFn = Arc<
    dyn for<'a> Fn(
            &'a Command,
            &'a Arc<RwLock<ServerMetadata>>,
        ) -> Pin<Box<dyn Future<Output = Result<Resp, CommandError>> + Send + 'a>>
        + Send
        + Sync,
>;

#[derive(Default)]
pub struct CommandsReg {
    commands: HashMap<&'static str, CommandFn>,
}

macro_rules! register_commands {
    ($($name:literal => $func:ident),* $(,)?) => {
        {
            let mut m: CommandsReg = CommandsReg::default();
            $(
                m.commands.insert(
                    $name,
                    Arc::new(move |command, metadata| Box::pin($func(&command, metadata)))
                );
            )*
            m
        }
    };
}

static COMMANDS_REGISTRY: LazyLock<CommandsReg> = LazyLock::new(|| {
    register_commands! {
        "blpop" => blpop,
        "config" => config,
        "echo" => echo,
        "get" => get,
        "incr" => incr,
        "info" => info,
        "keys" => keys,
        "llen" => llen,
        "lpop" => lpop,
        "lpush" => lpush,
        "lrange" => lrange,
        "ping" => ping,
        "replconf" => replconf,
        "rpush" => rpush,
        "set" => set,
        "subscribe" => subscribe,
        "type" => type_fn,
        "wait" => wait,
        "xadd" => xadd,
        "xrange" => xrange,
        "xread" => xread,
    }
});

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Client,
    Master,
}

pub async fn execute(command: &Command, server_metadata: &Arc<RwLock<ServerMetadata>>) -> Resp {
    let lowered = command.cmd.to_lowercase();
    match COMMANDS_REGISTRY.commands.get(lowered.as_str()) {
        Some(function) => function(command, server_metadata)
            .await
            .unwrap_or_else(|e| e.as_resp()),
        None => {
            eprintln!("unknown command {:?}", command.cmd);
            CommandError::CommandNotFound(command.cmd.clone()).as_resp()
        }
    }
}
pub async fn run_command(
    stream: Arc<RwLock<TcpStream>>,
    command: &Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
    origin: Origin,
) {
    let lowered = command.cmd.to_lowercase();

    let is_getack = lowered == "replconf"
        && command
            .args
            .first()
            .is_some_and(|sub| sub.eq_ignore_ascii_case("getack"));
    let should_reply = origin == Origin::Client || is_getack;

    let reply = execute(command, server_metadata).await;
    if origin == Origin::Master {
        let metadata = server_metadata.read().await;
        let command_size = command.raw_cmd.len() as u64;

        metadata
            .master_repl_offset
            .fetch_add(command_size, Ordering::SeqCst);
    }

    if should_reply {
        _write_stream_and_flush(&stream, &reply.encode()).await;
    }
}

fn format_result(value: &DBEntry) -> Resp {
    match value.value() {
        Ok(v) => Resp::bulk(v.to_string()),
        Err(_) => Resp::NullBulk,
    }
}

pub(crate) async fn _write_stream_and_flush(stream: &Arc<RwLock<TcpStream>>, res: &str) {
    let mut stream = stream.write().await;
    let _ = stream
        .write_all(res.as_bytes())
        .await
        .map_err(|e| format!("Error while writing to the stream: {}", e));
    let _ = stream
        .flush()
        .await
        .map_err(|e| format!("Error while flushing the stream: {}", e));
}

fn _missing_entry(cmd: &str) -> CommandError {
    CommandError::StorageError(format!(
        "The ID sent in {} command id not found in the storage",
        cmd
    ))
}

fn _not_an_integer() -> CommandError {
    CommandError::InvalidArgument("value is not an integer or out of range".to_string())
}

fn not_positive() -> CommandError {
    CommandError::InvalidArgument("value is out of range, must be positive".to_string())
}
