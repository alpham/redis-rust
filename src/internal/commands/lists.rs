use crate::internal::{
    commands::CommandError,
    parser::{wrong_args, Command},
    resp::Resp,
    server::ServerMetadata,
    storage::{with_storage, DBEntry, LIST_WAITERS},
    types::ListType,
};
use std::{cmp::max, sync::Arc, time::Duration};
use tokio::sync::{oneshot, RwLock};
enum BlpopStart {
    Ready(String),
    Wait(oneshot::Receiver<String>),
}

#[derive(Debug, Clone, Copy)]
enum End {
    Left,
    Right,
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
pub(super) async fn blpop(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    blpop_run(command).await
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
fn lpop_inner(command: &Command, position: End) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    let mut num_pop_provided = true;
    let num_pop = match command.arg(1) {
        Ok(str_arg) => {
            let n = str_arg
                .parse::<i64>()
                .map_err(|_| super::_not_an_integer())?;
            usize::try_from(n).map_err(|_| super::not_positive())?
        }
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

async fn blpop_run(command: &Command) -> Result<Resp, CommandError> {
    let key = command.arg(0)?;
    let timeout_seconds: f64 = command.arg(1)?.parse().map_err(|_| {
        CommandError::InvalidArgument("timeout is not a float or out of range".to_string())
    })?;

    let timeout_duration = if timeout_seconds == 0.0 {
        Duration::MAX
    } else {
        Duration::try_from_secs_f64(timeout_seconds)
            .map_err(|_| CommandError::InvalidArgument("invalid timeout value".to_string()))?
    };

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

    match start {
        BlpopStart::Ready(result) => Ok(Resp::Array(vec![Resp::bulk(key), Resp::bulk(result)])),
        BlpopStart::Wait(rx) => match tokio::time::timeout(timeout_duration, rx).await {
            Ok(Ok(result)) => Ok(Resp::Array(vec![Resp::bulk(key), Resp::bulk(result)])),
            Ok(Err(_)) => Err(CommandError::StorageError(
                "blocked client was abondoned".to_string(),
            )),
            Err(_) => Ok(Resp::NullArray),
        },
    }
}

pub(super) async fn lpop(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    lpop_inner(command, End::Left)
}

pub(super) async fn lrange(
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
        let start = start.parse::<i32>().map_err(|_| super::_not_an_integer())?;
        let end = end.parse::<i32>().map_err(|_| super::_not_an_integer())?;
        // handling negative ranges
        let list_length = list.entries.len() as i32;
        let mut range_start = start as usize;
        let mut range_end = end as usize;
        if start < 0 {
            range_start = max(list_length + start, 0) as usize;
        }
        if end < 0 {
            range_end = max(list_length + end, 0) as usize;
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

pub(super) async fn rpush(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let length = xpush_inner(command, End::Right)?;
    Ok(Resp::from(length))
}

pub(super) async fn lpush(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let length = xpush_inner(command, End::Left)?;
    Ok(Resp::from(length))
}

pub(super) async fn llen(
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
