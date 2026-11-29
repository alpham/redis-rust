use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::internal::{
    commands::CommandError,
    parser::{wrong_args, Command},
    resp::Resp,
    server::ServerMetadata,
    storage::{with_storage, DBEntry, STREAM_ADDED},
    types::{StreamId, StreamType},
};
use tokio::{sync::RwLock, time::timeout};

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
pub(super) async fn xread(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    xread_run(command).await
}

pub(super) async fn xrange(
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
        let entry = storage
            .get(key)
            .ok_or_else(|| super::_missing_entry("xrange"))?;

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

pub(super) async fn xadd(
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
