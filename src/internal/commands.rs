use std::{
    cmp::max,
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use crate::internal::{
    parser::Command,
    parser::_wrong_args,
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
    #[error("unknown command '{0}'")]
    CommandNotFound(String),
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0}")]
    StorageError(String),
}

impl CommandError {
    fn as_resp(&self) -> Resp {
        Resp::error(self.to_string())
    }
}

pub type CommandFn = Arc<
    dyn for<'a> Fn(
            Arc<RwLock<TcpStream>>,
            Command,
            &'a Arc<RwLock<ServerMetadata>>,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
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
                    Arc::new(move |stream, command, metadata| Box::pin($func(stream, command, metadata)))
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

pub async fn run_command(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
    command_reg: &CommandsReg,
) {
    let lowered = command.cmd.to_lowercase();
    let mut cmd_key = lowered.as_str();
    if cmd_key == "type" {
        cmd_key = "type_fn";
    }

    match command_reg
        .commands
        .get(cmd_key)
        .ok_or_else(|| CommandError::CommandNotFound(command.cmd.clone()))
    {
        Ok(function) => function(stream, command, server_metadata).await,
        Err(e) => {
            eprintln!("Cannot find function with name \"{}\"", command.cmd);
            _write_stream_and_flush(&stream, &e.as_resp().encode()).await;
        }
    }
}

async fn replconf(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    match command.args.first() {
        Some(sub) => match sub.to_lowercase().as_str() {
            "getack" => _replconf_getack(stream, command, _server_metadata).await,
            "listening-port" => _replconf_listening_port(stream, command, _server_metadata).await,
            "capa" => _replconf_capa(stream, command, _server_metadata).await,
            _ => _replconf(stream, command, _server_metadata).await,
        },
        None => _replconf(stream, command, _server_metadata).await,
    }
}

async fn _replconf(
    stream: Arc<RwLock<TcpStream>>,
    _command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = Resp::simple("OK").encode();
    let mut stream = stream.write().await;
    let _ = stream.write_all(res.as_bytes()).await;
    let _ = stream.flush().await;
}

async fn _replconf_capa(
    stream: Arc<RwLock<TcpStream>>,
    _command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    // TODO: define capa functionality.
    _replconf(stream, _command, _server_metadata).await
}

async fn _replconf_listening_port(
    stream: Arc<RwLock<TcpStream>>,
    _command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    // TODO: define listening port functionality.
    _replconf(stream, _command, _server_metadata).await
}

async fn _replconf_getack(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let metadata = server_metadata.read().await;
    let repl_offset = metadata.master_repl_offset.load(Ordering::SeqCst);
    let offset_str = repl_offset.to_string();
    let res = format!(
        "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n",
        offset_str.len(),
        offset_str
    );
    _write_stream_and_flush(&stream, res.as_str()).await;
    let command_size = command.raw_cmd.len() as u64;
    metadata
        .master_repl_offset
        .fetch_add(command_size, Ordering::SeqCst);
}

async fn ping(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let metadata = server_metadata.read().await;
    match metadata.role {
        ServerRole::Primary => {
            let res = Resp::simple("PONG").encode();
            _write_stream_and_flush(&stream, res.as_str()).await;
        }
        ServerRole::Replica => {
            let command_size = command.raw_cmd.len() as u64;
            metadata
                .master_repl_offset
                .fetch_add(command_size, Ordering::SeqCst);
        }
    }
}

async fn wait(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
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
        let res = Resp::from(metadata.broadcast.receiver_count()).encode();
        _write_stream_and_flush(&stream, res.as_str()).await;
    } else {
        // Broadcast REPLCONF GETACK * to all replicas
        let getack_cmd = "*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n".to_string();
        _sync_replicas(getack_cmd, &metadata.broadcast).await;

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
        let res = Resp::from(count).encode();
        _write_stream_and_flush(&stream, res.as_str()).await;
    }
}

async fn echo(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let echo_arg = command.arg(0).unwrap_or("");
    let res = Resp::bulk(echo_arg).encode();
    _write_stream_and_flush(&stream, res.as_str()).await;
}

async fn set(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let metadata = server_metadata.read().await;
    let args = &command.args;
    let key = match command.arg(0) {
        Ok(k) => k,
        Err(e) => {
            _write_stream_and_flush(&stream, &e.as_resp().encode()).await;
            return;
        }
    };
    match command.arg(1) {
        Ok(value) => {
            let mut db_entry = DBEntry::from_string(value);
            if command.arg(2).unwrap_or("").to_lowercase() == "px" {
                let _ = db_entry.set_ttl(args.get(3));
            }
            set_inner(key, db_entry);
            if matches!(metadata.role, ServerRole::Primary) {
                let res = Resp::simple("OK").encode();
                _write_stream_and_flush(&stream, res.as_str()).await;
            }
            let command_size = command.raw_cmd.len() as u64;
            _sync_replicas(command.raw_cmd, &metadata.broadcast).await;

            metadata
                .master_repl_offset
                .fetch_add(command_size, Ordering::SeqCst);
        }
        Err(e) => {
            _write_stream_and_flush(&stream, &e.as_resp().encode()).await;
        }
    }
}

fn set_inner(key: &str, db_entry: DBEntry) {
    with_storage(|storage| {
        storage.insert(key.to_string(), db_entry);
    })
}

async fn _sync_replicas(raw_command: String, sender: &broadcast::Sender<Arc<Vec<u8>>>) {
    if sender.receiver_count() > 0 {
        let v = Arc::new(raw_command.into_bytes());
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
        .and_then(|value| value.as_any().downcast_ref::<StreamType>())
        .and_then(StreamType::last_id)
        .unwrap_or_default()
}

fn parse_block(options: &[String]) -> Result<Blocking, CommandError> {
    let Some(position) = options.iter().position(|o| "block".eq_ignore_ascii_case(o)) else {
        return Ok(Blocking::No);
    };

    let value = options
        .get(position + 1)
        .ok_or_else(|| _wrong_args("xread"))?;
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
        .ok_or_else(|| _wrong_args("xread"))?;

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
    let stream = entry
        .value()?
        .as_any()
        .downcast_ref::<StreamType>()
        .ok_or_else(_wrong_type)?;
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
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = match xread_run(&command).await {
        Ok(resp) => resp,
        Err(e) => e.as_resp(),
    };
    _write_stream_and_flush(&stream, res.encode().as_str()).await;
}

async fn xrange(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = match xrange_inner(command) {
        Ok(stream_entity) => stream_entity,
        Err(e) => e.as_resp().encode(),
    };
    _write_stream_and_flush(&stream, res.as_str()).await;
}

fn xrange_inner(command: Command) -> Result<String, CommandError> {
    // Create the stream
    let key = command.arg(0)?;
    let start = command.arg(1)?;
    let end = command.arg(2)?;
    with_storage(|storage| {
        let entry = storage.get(key).ok_or_else(|| _missing_entry("xrange"))?;

        let stream = entry
            .value()?
            .as_any()
            .downcast_ref::<StreamType>()
            .ok_or_else(_wrong_type)?;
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

        Ok(StreamType::to_resp(range).encode())
    })
}

async fn xadd(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = match xadd_inner(command) {
        Ok(id) => Resp::bulk(id.to_string()).encode(),
        Err(e) => e.as_resp().encode(),
    };

    _write_stream_and_flush(&stream, res.as_str()).await;
}

fn xadd_inner(command: Command) -> Result<StreamId, CommandError> {
    // Create the stream
    let key = command.arg(0)?;
    let stream_id_str = command.arg(1)?;
    let rest = command.args.get(2..).unwrap_or(&[]);
    if rest.is_empty() {
        return Err(_wrong_args("xadd"));
    }

    let stream_id = with_storage(|storage| {
        let entry = storage
            .entry(key.to_string())
            .or_insert_with(|| DBEntry::from_stream(StreamType::default()));
        let stream = entry
            .value_mut()?
            .as_any_mut()
            .downcast_mut::<StreamType>()
            .ok_or_else(_wrong_type)?;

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

    Ok(stream_id)
}

async fn rpush(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = match xpush_inner(command, false, false) {
        Ok(length) => Resp::from(length).encode(),
        Err(e) => e.as_resp().encode(),
    };
    _write_stream_and_flush(&stream, res.as_str()).await;
}

async fn lpush(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = match xpush_inner(command, true, false) {
        Ok(length) => Resp::from(length).encode(),
        Err(e) => e.as_resp().encode(),
    };
    _write_stream_and_flush(&stream, res.as_str()).await;
}

async fn llen(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = match xpush_inner(command, true, true) {
        Ok(length) => Resp::from(length).encode(),
        Err(e) => e.as_resp().encode(),
    };
    _write_stream_and_flush(&stream, res.as_str()).await;
}

fn xpush_inner(
    command: Command,
    insert_to_left: bool,
    query_only: bool,
) -> Result<usize, CommandError> {
    let cmd = command.cmd.as_str();
    let key = command.arg(0)?;

    let list_len = with_storage(|storage| {
        let entry = storage
            .entry(key.to_string())
            .or_insert_with(|| DBEntry::from_list(ListType::default()));
        let list = entry
            .value_mut()?
            .as_any_mut()
            .downcast_mut::<ListType>()
            .ok_or_else(_wrong_type)?;
        if !query_only {
            let values = command.args.get(1..).unwrap_or(&[]).to_owned();
            if values.is_empty() {
                return Err(_wrong_args(cmd));
            }

            for value in values {
                let index = if insert_to_left {
                    0
                } else {
                    list.entries.len()
                };
                list.entries.insert(index, value);
            }
        }
        let len = list.entries.len();
        if !query_only {
            serve_blocked_clients(key, list)
        }
        Ok(len)
    })?;

    Ok(list_len)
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
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = match blpop_run(&command).await {
        Ok(resp) => resp.encode(),
        Err(e) => e.as_resp().encode(),
    };

    _write_stream_and_flush(&stream, &res).await;
}

async fn blpop_run(command: &Command) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    let _timeout: f64 = command.arg(1)?.parse().map_err(|_| {
        CommandError::InvalidArgument("timeout is not a float or out of range".to_string())
    })?;

    let start = with_storage(|storage| -> Result<BlpopStart, CommandError> {
        if let Some(entry) = storage.get_mut(key) {
            let list = entry
                .value_mut()?
                .as_any_mut()
                .downcast_mut::<ListType>()
                .ok_or_else(_wrong_type)?;
            if let Some(value) = list.entries.pop_front() {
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
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = match xpop_inner(command, true) {
        Ok(result) => {
            if result.len() == 1 {
                result.first().unwrap().encode()
            } else {
                Resp::Array(result).encode()
            }
        }
        Err(e) => e.as_resp().encode(),
    };
    _write_stream_and_flush(&stream, res.as_str()).await;
}

fn xpop_inner(command: Command, from_left: bool) -> Result<Vec<Resp>, CommandError> {
    let key = command.arg(0)?;
    let num_pop = command
        .arg(1)
        .unwrap_or("1")
        .parse::<i32>()
        .map_err(|_| _not_an_integer())?;

    let pop_item = with_storage(|storage| {
        let entry = storage
            .entry(key.to_string())
            .or_insert_with(|| DBEntry::from_list(ListType::default()));
        let list = entry
            .value_mut()?
            .as_any_mut()
            .downcast_mut::<ListType>()
            .ok_or_else(_wrong_type)?;

        let mut result: Vec<Resp> = Vec::new();

        for _ in 0..num_pop {
            let item = if from_left {
                list.entries.pop_front().ok_or_else(|| {
                    CommandError::StorageError("cannot find eleemnts to pop".to_string())
                })?
            } else {
                list.entries.pop_back().ok_or_else(|| {
                    CommandError::StorageError("cannot find eleemnts to pop".to_string())
                })?
            };
            result.push(Resp::bulk(item))
        }

        Ok(result)
    })?;

    Ok(pop_item)
}

async fn lrange(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = match lrange_inner(command) {
        Ok(resp) => resp.encode(),
        Err(e) => e.as_resp().encode(),
    };
    _write_stream_and_flush(&stream, res.as_str()).await;
}

fn lrange_inner(command: Command) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    let start = command.arg(1)?;
    let end = command.arg(2)?;
    with_storage(|storage| {
        let empty_arr = Resp::Array(vec![]);
        let entry = storage
            .entry(key.to_string())
            .or_insert_with(|| DBEntry::from_list(ListType::default()));
        let list = entry
            .value()?
            .as_any()
            .downcast_ref::<ListType>()
            .ok_or_else(_wrong_type)?;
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
            return Ok(empty_arr);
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
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let key = match command.arg(0) {
        Ok(k) => k,
        Err(e) => {
            _write_stream_and_flush(&stream, &e.as_resp().encode()).await;
            return;
        }
    };
    let res = get_inner(key);
    _write_stream_and_flush(&stream, res.as_str()).await;
}

fn get_inner(key: &str) -> String {
    with_storage(|storage| match storage.get(key) {
        Some(val) => format_result(val),
        None => Resp::NullBulk.encode(),
    })
}

async fn type_fn(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let key = match command.arg(0) {
        Ok(k) => k,
        Err(e) => {
            _write_stream_and_flush(&stream, &e.as_resp().encode()).await;
            return;
        }
    };
    let res = type_fn_inner(key);
    _write_stream_and_flush(&stream, res.as_str()).await;
}

fn type_fn_inner(key: &str) -> String {
    with_storage(|storage| match storage.get(key) {
        Some(entry) => Resp::simple(entry.value().unwrap().type_name()).encode(),
        None => Resp::simple("none").encode(),
    })
}

async fn info(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let info_section = match command.arg(0) {
        Ok(i) => i,
        Err(e) => {
            _write_stream_and_flush(&stream, &e.as_resp().encode()).await;
            return;
        }
    };
    let metadata = server_metadata.read().await;
    if info_section == "replication" {
        match server_info::get_server_info(&metadata) {
            Ok(res) => {
                _write_stream_and_flush(&stream, res.as_str()).await;
            }
            Err(_) => {
                eprintln!("Cannot return replication info");
            }
        }
    }
}

async fn keys(
    stream: Arc<RwLock<TcpStream>>,
    _command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let res = keys_inner();
    _write_stream_and_flush(&stream, res.as_str()).await;
}

fn keys_inner() -> String {
    with_storage(|storage| Resp::Array(storage.keys().map(Resp::bulk).collect()).encode())
}

async fn incr(
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let key = match command.arg(0) {
        Ok(k) => k,
        Err(e) => {
            _write_stream_and_flush(&stream, &e.as_resp().encode()).await;
            return;
        }
    };
    let res = match incr_inner(key) {
        Ok(value) => Resp::Integer(value).encode(),
        Err(e) => e.as_resp().encode(),
    };
    _write_stream_and_flush(&stream, res.as_str()).await;
}

fn incr_inner(key: &str) -> Result<i64, CommandError> {
    with_storage(|storage| {
        let entry = storage
            .entry(key.to_string())
            .or_insert_with(|| DBEntry::from_string("0"));
        let value = entry
            .value_mut()?
            .as_any_mut()
            .downcast_mut::<String>()
            .ok_or_else(_wrong_type)?;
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
    stream: Arc<RwLock<TcpStream>>,
    command: Command,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
) {
    let metadata = server_metadata.read().await;
    let operation = match command.arg(0) {
        Ok(o) => o,
        Err(e) => {
            _write_stream_and_flush(&stream, &e.as_resp().encode()).await;
            return;
        }
    };
    if operation.to_lowercase() == "get" {
        let config_name = match command.arg(1) {
            Ok(c) => c,
            Err(e) => {
                _write_stream_and_flush(&stream, &e.as_resp().encode()).await;
                return;
            }
        };
        let config_val = match config_name.to_lowercase().as_str() {
            "dir" => metadata.dir.to_string_lossy().to_string(),
            "dbfilename" => metadata.dbfilename.clone(),
            _ => String::new(),
        };
        let response_vec = vec![config_name.to_string(), config_val];
        let res = Resp::Array(response_vec.into_iter().map(Resp::bulk).collect()).encode();
        _write_stream_and_flush(&stream, res.as_str()).await;
    }
}

fn format_result(value: &DBEntry) -> String {
    match value.value() {
        Ok(v) => Resp::bulk(v.to_string()).encode(),
        Err(_) => Resp::NullBulk.encode(),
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

fn _wrong_type() -> CommandError {
    CommandError::StorageError(
        "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
    )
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
