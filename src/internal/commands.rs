use std::{
    cmp::max,
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use crate::internal::{
    parser::{wrong_args, Command},
    resp::Resp,
    storage::{with_storage, DBEntry, LIST_WAITERS, STREAM_ADDED},
    types::{StreamId, StreamType},
};
use crate::internal::{server::ServerMetadata, types::ListType};
use crate::internal::{server::ServerRole, server_info};
use thiserror::Error;
use tokio::{
    io::AsyncWriteExt,
    net::TcpStream,
    sync::{broadcast, oneshot, RwLock},
    time::timeout,
};

#[derive(Debug, Error)]
pub enum CommandError {
    #[error("ERR unknown command '{0}'")]
    CommandNotFound(String),
    #[error("ERR {0}")]
    InvalidArgument(String),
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

impl PartialEq for CommandsReg {
    fn eq(&self, other: &Self) -> bool {
        self.commands.keys().eq(other.commands.keys())
    }
}

macro_rules! register_commands {
    ($($name:ident => $func:ident),* $(,)?) => {
        {
            let mut m: CommandsReg = CommandsReg::default();
            $(
                m.commands.insert(
                    stringify!($name),
                    Arc::new(move |command, metadata| Box::pin($func(&command, metadata)))
                );
            )*
            m
        }
    };
}

lazy_static! {
    pub static ref MASTER_REPLICA_COMMANDS: CommandsReg = register_commands! {
        blpop => blpop,
        config => config,
        echo => echo,
        get => get,
        incr => incr,
        info => info,
        keys => keys,
        llen => llen,
        lpop => lpop,
        lpush => lpush,
        lrange => lrange,
        ping => ping,
        replconf => replconf,
        rpush => rpush,
        set => set,
        type_fn => type_fn,
        xadd => xadd,
        xrange => xrange,
        xread => xread,
    };
}

lazy_static! {
    pub static ref COMMANDS_REGISTRY: CommandsReg = register_commands! {
        blpop => blpop,
        config => config,
        echo => echo,
        get => get,
        incr => incr,
        info => info,
        keys=> keys,
        llen => llen,
        lpop => lpop,
        lpush => lpush,
        lrange => lrange,
        ping => ping,
        replconf => replconf,
        rpush => rpush,
        set => set,
        type_fn => type_fn,
        wait => wait,
        xadd => xadd,
        xrange => xrange,
        xread => xread,
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Client,
    Master,
}

pub async fn run_command(
    stream: Arc<RwLock<TcpStream>>,
    command: &Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
    command_reg: &CommandsReg,
    origin: Origin,
) {
    let lowered = command.cmd.to_lowercase();
    let cmd_key = if lowered == "type" {
        "type_fn"
    } else {
        lowered.as_str()
    };

    let is_getack = lowered == "replconf"
        && command
            .args
            .first()
            .is_some_and(|sub| sub.eq_ignore_ascii_case("getack"));
    let should_reply = origin == Origin::Client || is_getack;

    let reply = match command_reg.commands.get(cmd_key) {
        Some(function) => function(command, server_metadata)
            .await
            .unwrap_or_else(|e| e.as_resp()),
        None => {
            eprintln!("unknown command {:?}", command.cmd);
            CommandError::CommandNotFound(command.cmd.clone()).as_resp()
        }
    };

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

async fn replconf(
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

async fn ping(
    _command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    Ok(Resp::simple("PONG"))
}

async fn wait(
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

async fn echo(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let echo_arg = command.arg(0).unwrap_or("");
    Ok(Resp::bulk(echo_arg))
}

async fn set(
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

async fn _sync_replicas(raw_command: &str, sender: &broadcast::Sender<Arc<Vec<u8>>>) {
    if sender.receiver_count() > 0 {
        let v = Arc::new(raw_command.to_string().into_bytes());
        let _ = sender.send(v);
    }
}

enum Blocking {
    No,
    Forever,
    For(Duration),
}

struct XReadRequest {
    blocking: Blocking,
    pairs: Vec<(String, StreamId)>,
}
fn last_id(storage: &HashMap<String, DBEntry>, key: &str) -> StreamId {
    storage
        .get(key)
        .and_then(|entry| entry.value().ok())
        .and_then(|value| value.as_stream().ok())
        .and_then(StreamType::last_id)
        .unwrap_or_default()
}

fn parse_block(options: &[String]) -> Result<Blocking, CommandError> {
    let Some(position) = options.iter().position(|o| "block".eq_ignore_ascii_case(o)) else {
        return Ok(Blocking::No);
    };

    let value = options
        .get(position + 1)
        .ok_or_else(|| wrong_args("xread"))?;
    let millis: u64 = value.parse().map_err(|_| {
        CommandError::InvalidArgument("timeout is not an integer or out of range".to_string())
    })?;
    Ok(match millis {
        0 => Blocking::Forever,
        n => Blocking::For(Duration::from_millis(n)),
    })
}

fn parse_xread(command: &Command) -> Result<XReadRequest, CommandError> {
    let args = &command.args;

    let position = args
        .iter()
        .position(|s| "streams".eq_ignore_ascii_case(s))
        .ok_or_else(|| wrong_args("xread"))?;

    let blocking = parse_block(&args[..position])?;
    let rest = &args[position + 1..];
    if rest.is_empty() || rest.len() % 2 == 1 {
        return Err(CommandError::InvalidArgument(
            "Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified"
                .to_string(),
        ));
    }

    let (keys, ids) = rest.split_at(rest.len() / 2);

    let pairs = with_storage(|storage| {
        keys.iter()
            .zip(ids)
            .map(|(key, id)| {
                let after = if id == "$" {
                    last_id(storage, key)
                } else {
                    StreamId::try_from(id.as_str())?
                };
                Ok((key.clone(), after))
            })
            .collect::<Result<Vec<_>, CommandError>>()
    })?;

    Ok(XReadRequest { blocking, pairs })
}

fn stream_to_resp(
    entry: &DBEntry,
    key: &str,
    after: StreamId,
) -> Result<Option<Resp>, CommandError> {
    let stream = entry.value()?.as_stream()?;
    let mut range = stream.entries_after(after).peekable();
    if range.peek().is_none() {
        return Ok(None);
    }

    Ok(Some(Resp::Array(vec![
        Resp::bulk(key),
        StreamType::to_resp(range),
    ])))
}

fn xread_once(pairs: &[(String, StreamId)]) -> Result<Option<Resp>, CommandError> {
    with_storage(|storage| {
        let mut res = Vec::new();

        for (key, after) in pairs {
            let Some(entry) = storage.get(key) else {
                continue;
            };

            if let Some(item) = stream_to_resp(entry, key, *after)? {
                res.push(item);
            }
        }

        if res.is_empty() {
            return Ok(None);
        }

        Ok(Some(Resp::Array(res)))
    })
}

async fn poll_until_data(pairs: &[(String, StreamId)]) -> Result<Resp, CommandError> {
    loop {
        let notified = STREAM_ADDED.notified();
        if let Some(resp) = xread_once(pairs)? {
            return Ok(resp);
        }
        notified.await;
    }
}
async fn xread_run(command: &Command) -> Result<Resp, CommandError> {
    let request = parse_xread(command)?;

    let found = match request.blocking {
        Blocking::No => xread_once(&request.pairs)?,
        Blocking::Forever => Some(poll_until_data(&request.pairs).await?),
        Blocking::For(duration) => match timeout(duration, poll_until_data(&request.pairs)).await {
            Ok(result) => Some(result?),
            Err(_elapsed) => None,
        },
    };

    Ok(found.unwrap_or(Resp::NullArray))
}
async fn xread(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    xread_run(command).await
}

async fn xrange(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    xrange_inner(command)
}

fn xrange_inner(command: &Command) -> Result<Resp, CommandError> {
    // Create the stream
    let key = command.arg(0)?;
    let start = command.arg(1)?;
    let end = command.arg(2)?;
    with_storage(|storage| {
        let entry = storage.get(key).ok_or_else(|| _missing_entry("xrange"))?;

        let stream = entry.value()?.as_stream()?;
        let start_stream = if start == "-" {
            StreamId { millis: 0, seq: 0 }
        } else {
            StreamId::try_from(start)?
        };

        let end_stream = if end == "+" {
            StreamId {
                millis: u64::MAX,
                seq: u64::MAX,
            }
        } else {
            StreamId::try_from(end)?
        };
        let range = stream.entries_range(start_stream, end_stream);

        Ok(StreamType::to_resp(range))
    })
}

async fn xadd(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    xadd_inner(command)
}

fn xadd_inner(command: &Command) -> Result<Resp, CommandError> {
    // Create the stream
    let key = command.arg(0)?;
    let stream_id_str = command.arg(1)?;
    let rest = command.args.get(2..).unwrap_or(&[]);
    if rest.is_empty() {
        return Err(wrong_args("xadd"));
    }

    let stream_id = with_storage(|storage| {
        let entry = storage
            .entry(key.to_string())
            .or_insert_with(|| DBEntry::from_stream(StreamType::default()));
        let stream = entry.value_mut()?.as_stream_mut()?;
        let stream_id = stream.parse_stream_id(stream_id_str)?;
        let fields: Vec<(String, String)> = rest
            .chunks_exact(2)
            .map(|c| (c[0].clone(), c[1].clone()))
            .collect();

        stream.add(stream_id, fields)
    })?;

    // Lock released. Wake readers only after the entry is visible — and only after
    // we're no longer holding the lock they'll immediately need.
    STREAM_ADDED.notify_waiters();

    Ok(Resp::bulk(stream_id.to_string()))
}

async fn rpush(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let length = xpush_inner(command, End::Right)?;
    Ok(Resp::from(length))
}

async fn lpush(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let length = xpush_inner(command, End::Left)?;
    Ok(Resp::from(length))
}

async fn llen(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let length = get_list_len(command)?;
    Ok(Resp::from(length))
}

fn get_list_len(command: &Command) -> Result<usize, CommandError> {
    let key = command.arg(0)?;

    with_storage(|storage| {
        let Some(entry) = storage.get(key) else {
            return Ok(0);
        };
        let list = entry.value()?.as_list()?;
        Ok(list.entries.len())
    })
}
#[derive(Debug, Clone, Copy)]
enum End {
    Left,
    Right,
}

fn xpush_inner(command: &Command, position: End) -> Result<usize, CommandError> {
    let cmd = command.cmd.as_str();
    let key = command.arg(0)?;

    let values = command
        .args
        .get(1..)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| wrong_args(cmd))?;
    with_storage(|storage| {
        let entry = storage
            .entry(key.to_string())
            .or_insert_with(|| DBEntry::from_list(ListType::default()));
        let list = entry.value_mut()?.as_list_mut()?;

        for value in values {
            match position {
                End::Left => list.entries.push_front(value.clone()),
                End::Right => list.entries.push_back(value.clone()),
            };
        }

        let len = list.entries.len();
        serve_blocked_clients(key, list);

        if list.entries.is_empty() {
            storage.remove(key);
        }

        Ok(len)
    })
}

fn serve_blocked_clients(key: &str, list: &mut ListType) {
    let mut waiters = LIST_WAITERS.lock().unwrap_or_else(|e| e.into_inner());
    let Some(queue) = waiters.get_mut(key) else {
        return;
    };

    while let Some(tx) = queue.pop_front() {
        let Some(value) = list.entries.pop_front() else {
            queue.push_front(tx);
            break;
        };
        if let Err(value) = tx.send(value) {
            list.entries.push_front(value);
        }
    }
    if queue.is_empty() {
        waiters.remove(key);
    }
}

enum BlpopStart {
    Ready(String),
    Wait(oneshot::Receiver<String>),
}

async fn blpop(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    blpop_run(command).await
}

async fn blpop_run(command: &Command) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    let _timeout: f64 = command.arg(1)?.parse().map_err(|_| {
        CommandError::InvalidArgument("timeout is not a float or out of range".to_string())
    })?;

    let start = with_storage(|storage| -> Result<BlpopStart, CommandError> {
        if let Some(entry) = storage.get_mut(key) {
            let list = entry.value_mut()?.as_list_mut()?;
            if let Some(value) = list.entries.pop_front() {
                if list.entries.is_empty() {
                    storage.remove(key);
                }
                return Ok(BlpopStart::Ready(value));
            }
        }

        let (tx, rx) = oneshot::channel();
        LIST_WAITERS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key.to_string())
            .or_default()
            .push_back(tx);
        Ok(BlpopStart::Wait(rx))
    })?;

    let value = match start {
        BlpopStart::Ready(value) => value,
        BlpopStart::Wait(rx) => rx
            .await
            .map_err(|_| CommandError::StorageError("blocked client was abondoned".to_string()))?,
    };
    Ok(Resp::Array(vec![Resp::bulk(key), Resp::bulk(value)]))
}

async fn lpop(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    xpop_inner(command, End::Left)
}

fn xpop_inner(command: &Command, position: End) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    let mut num_pop_provided = true;
    let num_pop = match command.arg(1) {
        Ok(str_arg) => str_arg.parse::<usize>().map_err(|_| _not_an_integer())?,
        Err(_) => {
            num_pop_provided = false;
            1
        }
    };

    with_storage(|storage| {
        let Some(entry) = storage.get_mut(key) else {
            let res = if num_pop_provided {
                Resp::NullArray
            } else {
                Resp::NullBulk
            };
            return Ok(res);
        };
        let list = entry.value_mut()?.as_list_mut()?;

        let mut result: Vec<Resp> = Vec::new();
        for _ in 0..num_pop {
            let item = match position {
                End::Left => list.entries.pop_front(),
                End::Right => list.entries.pop_back(),
            };

            match item {
                Some(i) => result.push(Resp::bulk(i)),
                None => break,
            }
        }

        if list.entries.is_empty() {
            storage.remove(key);
        }

        if num_pop_provided {
            return Ok(Resp::Array(result));
        }

        Ok(result.into_iter().next().unwrap_or(Resp::NullBulk))
    })
}

async fn lrange(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    lrange_inner(command)
}

fn lrange_inner(command: &Command) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    let start = command.arg(1)?;
    let end = command.arg(2)?;
    with_storage(|storage| {
        let Some(entry) = storage.get(key) else {
            return Ok(Resp::Array(vec![]));
        };
        let list = entry.value()?.as_list()?;
        let mut _start = start.parse::<i32>().map_err(|_| _not_an_integer())?;
        let mut _end = end.parse::<i32>().map_err(|_| _not_an_integer())?;
        // handling negative ranges
        let list_length = list.entries.len() as i32;
        let mut range_start = _start as usize;
        let mut range_end = _end as usize;
        if _start < 0 {
            range_start = max(list_length + _start, 0) as usize;
        }
        if _end < 0 {
            range_end = max(list_length + _end, 0) as usize;
        }

        // handling edge cases.
        if range_start > range_end || range_start >= list.entries.len() {
            return Ok(Resp::Array(vec![]));
        }
        if range_end >= list.entries.len() {
            range_end = list.entries.len() - 1;
        }
        Ok(ListType::to_resp(
            list.entries.range(range_start..=range_end),
        ))
    })
}

async fn get(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    Ok(get_inner(key))
}

fn get_inner(key: &str) -> Resp {
    with_storage(|storage| match storage.get(key) {
        Some(val) => format_result(val),
        None => Resp::NullBulk,
    })
}

async fn type_fn(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    Ok(type_fn_inner(key))
}

fn type_fn_inner(key: &str) -> Resp {
    with_storage(|storage| match storage.get(key) {
        Some(entry) => Resp::simple(entry.value().unwrap().type_name()),
        None => Resp::simple("none"),
    })
}

async fn info(
    command: &Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let info_section = command.arg(0)?;
    let metadata = server_metadata.read().await;
    if info_section == "replication" {
        server_info::get_server_info(&metadata)
    } else {
        Ok(Resp::bulk(""))
    }
}

async fn keys(
    _command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    Ok(with_storage(|storage| {
        Resp::Array(storage.keys().map(Resp::bulk).collect())
    }))
}

async fn incr(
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
            .map_err(|_| _not_an_integer())?
            .checked_add(1)
            .ok_or_else(|| {
                CommandError::InvalidArgument("increment or decrement would overflow".to_string())
            })?;
        *value = new_value.to_string();
        Ok(new_value)
    })
}

async fn config(
    command: &Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let metadata = server_metadata.read().await;
    let operation = command.arg(0)?;
    if operation.to_lowercase() == "get" {
        let config_name = command.arg(1)?;
        let config_val = match config_name.to_lowercase().as_str() {
            "dir" => metadata.dir.to_string_lossy().to_string(),
            "dbfilename" => metadata.dbfilename.clone(),
            _ => String::new(),
        };
        let response_vec = vec![config_name.to_string(), config_val];
        Ok(Resp::Array(
            response_vec.into_iter().map(Resp::bulk).collect(),
        ))
    } else {
        Err(CommandError::InvalidArgument(format!(
            "invalid argument config \"{operation}\""
        )))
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
    CommandError::InvalidArgument("value is out of range, must be positive".to_string())
}
