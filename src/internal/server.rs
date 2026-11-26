use crate::internal::{
    commands::{self, Origin},
    parser, rdb,
};
use std::{
    error::Error,
    fmt::{Display, Formatter, Result as FmtResult},
    io::{Error as IOError, ErrorKind},
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use super::cli::Replicaof;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{broadcast, Notify, RwLock},
};

#[derive(Debug, PartialEq, Eq)]
pub enum ServerRole {
    Primary,
    Replica,
}

impl Display for ServerRole {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            ServerRole::Primary => write!(f, "master"),
            ServerRole::Replica => write!(f, "slave"),
        }
    }
}

#[derive(Debug)]
pub struct ServerMetadata {
    pub role: ServerRole,
    pub master_replid: String,
    pub master_repl_offset: AtomicU64,
    pub replica_offsets: Vec<Arc<AtomicU64>>,
    pub ack_notify: Arc<Notify>,
    pub broadcast: broadcast::Sender<Arc<Vec<u8>>>,
    pub dir: PathBuf,
    pub dbfilename: String,
    _port: u16,
    _host: String,
}

#[derive(Default)]
struct TxState {
    in_multi: bool,
    queue: Vec<parser::Command>,
}

fn get_master_replid() -> String {
    "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb".to_string()
}

fn get_master_repl_offset() -> AtomicU64 {
    AtomicU64::new(0)
}

pub async fn start_server(
    host: &str,
    port: u16,
    replicaof: Option<Replicaof>,
    dir: Option<PathBuf>,
    dbfilename: Option<String>,
) -> Result<(), Box<dyn Error>> {
    let address = format!("{}:{}", host, port);
    let listener = TcpListener::bind(address).await?;
    let metadata = Arc::new(RwLock::new(ServerMetadata {
        _port: port,
        _host: host.to_string(),

        master_replid: get_master_replid(),
        master_repl_offset: get_master_repl_offset(),
        role: match replicaof {
            Some(_) => ServerRole::Replica,
            None => ServerRole::Primary,
        },
        // The `0` here is to get the sender only, we don't need the receiver here.
        broadcast: broadcast::channel(16).0,
        replica_offsets: Vec::new(),
        ack_notify: Arc::new(Notify::new()),
        dir: dir.unwrap_or_default(),
        dbfilename: dbfilename.unwrap_or_default(),
    }));

    // Configuring the replica.
    configure_replica(&replicaof, &metadata).await;
    {
        let meta = metadata.read().await;
        rdb::load_rdb(&meta.dir, &meta.dbfilename).await;
    }

    while let Ok((stream, _)) = listener.accept().await {
        let cloned_metadata = Arc::clone(&metadata);
        let stream = Arc::new(RwLock::new(stream));
        tokio::spawn(async move {
            handle_client(stream, &cloned_metadata, Origin::Client).await;
        });
    }
    Ok(())
}

async fn configure_replica(replicaof: &Option<Replicaof>, metadata: &Arc<RwLock<ServerMetadata>>) {
    if let Some(replicaof) = replicaof {
        if let Ok(mut stream) =
            TcpStream::connect(format!("{}:{}", replicaof.host, replicaof.port)).await
        {
            let _ = ping_master(&mut stream).await;
            let _ = replicaconf_master(&mut stream).await;
            let _ = psync_master(&mut stream).await;
            if let Err(e) = consume_rdb_file(&mut stream).await {
                eprintln!("Failed to consume RDB file: {}", e);
                return;
            }
            let stream = Arc::new(RwLock::new(stream));
            let cloned_metadata = Arc::clone(metadata);

            tokio::spawn(async move {
                handle_client(stream, &cloned_metadata, Origin::Master).await;
            });
        }
    }
}

async fn consume_rdb_file(stream: &mut TcpStream) -> Result<(), String> {
    let mut byte = [0u8; 1];
    loop {
        stream
            .read_exact(&mut byte)
            .await
            .map_err(|e| e.to_string())?;
        if byte[0] == b'$' {
            break;
        }
    }

    let mut len_bytes = Vec::new();
    loop {
        stream
            .read_exact(&mut byte)
            .await
            .map_err(|e| e.to_string())?;
        if byte[0] == b'\r' {
            stream
                .read_exact(&mut byte)
                .await
                .map_err(|e| e.to_string())?;
            break;
        }
        len_bytes.push(byte[0]);
    }

    let len: usize = std::str::from_utf8(&len_bytes)
        .map_err(|e| e.to_string())?
        .parse()
        .map_err(|_| "Invalid RDB length".to_string())?;

    let mut rdb = vec![0u8; len];
    stream
        .read_exact(&mut rdb)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

async fn handle_client(
    stream: Arc<RwLock<TcpStream>>,
    server_metadata: &Arc<RwLock<ServerMetadata>>,
    origin: Origin,
) {
    let mut buf = [0u8; 255];
    let command_reg = match origin {
        Origin::Client => &*commands::COMMANDS_REGISTRY,
        Origin::Master => &*commands::MASTER_REPLICA_COMMANDS,
    };
    let mut is_psync = false;
    let mut tx = TxState::default();
    loop {
        let mut locked_stream = stream.write().await;
        match locked_stream.read(&mut buf).await {
            Ok(0) => continue,
            Ok(length) => {
                drop(locked_stream);
                let commands = parser::parse_request(&buf[..length]).unwrap();
                for command in commands {
                    let name = command.cmd.to_lowercase();

                    match name.as_str() {
                        "psync" => {
                            is_psync = true;
                            break;
                        }
                        "multi" => {
                            let reply = if tx.in_multi {
                                "-Err MULTI calls can not be nested\r\n"
                            } else {
                                tx.in_multi = true;
                                "+OK\r\n"
                            };
                            commands::_write_stream_and_flush(&stream, reply).await;
                        }
                        "discard" => {
                            let reply = if tx.in_multi {
                                tx.in_multi = false;
                                tx.queue.clear();
                                "+OK\r\n"
                            } else {
                                "-ERR DISCARD without MULTI\r\n"
                            };
                            commands::_write_stream_and_flush(&stream, reply).await;
                        }
                        "exec" if !tx.in_multi => {
                            commands::_write_stream_and_flush(
                                &stream,
                                "-ERR EXEC without MULTI\r\n",
                            )
                            .await;
                        }
                        "exec" => {
                            tx.in_multi = false;
                            let queued = std::mem::take(&mut tx.queue);
                            commands::_write_stream_and_flush(
                                &stream,
                                &format!("*{}\r\n", queued.len()),
                            )
                            .await;
                            for queued_command in queued {
                                commands::run_command(
                                    Arc::clone(&stream),
                                    &queued_command,
                                    server_metadata,
                                    command_reg,
                                    origin,
                                )
                                .await;
                            }
                        }
                        _ if tx.in_multi => {
                            tx.queue.push(command);
                            commands::_write_stream_and_flush(&stream, "+QUEUED\r\n").await;
                        }
                        _ => {
                            let stream_clone = Arc::clone(&stream);
                            commands::run_command(
                                stream_clone,
                                &command,
                                server_metadata,
                                command_reg,
                                origin,
                            )
                            .await
                        }
                    }
                }

                if is_psync {
                    break;
                }
            }
            Err(_) => break,
        }
    }

    if is_psync {
        let tcp_stream = Arc::try_unwrap(stream)
            .expect("Should be sole owner")
            .into_inner();
        psync(tcp_stream, server_metadata).await;
    }
}

async fn _send_message_to_master(
    stream: &mut TcpStream,
    message: String,
) -> Result<String, String> {
    let mut result = [0; 32];
    let _ = stream.write_all(message.as_bytes()).await;
    if stream.flush().await.is_ok() {
        let _ = stream.read(result.as_mut()).await;
        let response = String::from_utf8_lossy(result.as_ref()).to_string();
        let _ = stream.flush().await;
        Ok(response)
    } else {
        Err("Cannot parse the response from server.".to_string())
    }
}

async fn ping_master(stream: &mut TcpStream) -> Result<String, String> {
    let message = "*1\r\n$4\r\nPING\r\n";
    _send_message_to_master(stream, message.to_string()).await
}

async fn replicaconf_master(stream: &mut TcpStream) -> Result<String, String> {
    let listening_port_msg = "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n";
    let capa_psync2 = "*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n";

    if _send_message_to_master(stream, listening_port_msg.to_string())
        .await
        .is_ok()
    {
        _send_message_to_master(stream, capa_psync2.to_string()).await
    } else {
        Err("Cannot configure listening port of the replica..".to_string())
    }
}

async fn psync_master(stream: &mut TcpStream) -> Result<String, String> {
    let psync_msg = "*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
    _send_message_to_master(stream, psync_msg.to_string()).await
}

async fn psync(mut stream: TcpStream, server_metadata: &Arc<RwLock<ServerMetadata>>) {
    let replica_offset = Arc::new(AtomicU64::new(0));
    {
        let mut metadata = server_metadata.write().await;
        metadata.replica_offsets.push(Arc::clone(&replica_offset));
    }
    let metadata = server_metadata.read().await;
    let repl_offset = metadata.master_repl_offset.load(Ordering::SeqCst);
    let res = format!("+FULLRESYNC {} {}\r\n", metadata.master_replid, repl_offset);
    let _ = stream.write_all(res.as_bytes()).await;
    let _ = stream.flush().await;

    let rdb_file = hex::decode("524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2")
    .map_err(|decode_err| IOError::new(ErrorKind::InvalidData, decode_err.to_string())).unwrap();

    let _ = stream
        .write_all(format!("${}\r\n", rdb_file.len()).as_bytes())
        .await;
    let _ = stream.write_all(rdb_file.as_slice()).await;
    let _ = stream.flush().await;
    let (read_half, write_half) = stream.into_split();

    let mut receiver = metadata.broadcast.subscribe();

    // Writer: forwards broadcast messages to replica.
    tokio::spawn(async move {
        let mut writer = write_half;
        while let Ok(data) = receiver.recv().await {
            let _ = writer.write_all(data.as_slice()).await;
            let _ = writer.flush().await;
        }
    });

    // Reader: reads ACK responses from replica.
    let replica_offset_clone = Arc::clone(&replica_offset);
    let ack_notify_clone = Arc::clone(&metadata.ack_notify);
    tokio::spawn(async move {
        let mut reader = read_half;
        let mut buf = [0u8; 256];
        loop {
            match reader.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    if let Ok(commands) = parser::parse_request(&buf[..n]) {
                        for cmd in commands {
                            if cmd.cmd.to_lowercase() == "replconf" {
                                if let Some(offset_str) = cmd.args.get(1) {
                                    if let Ok(offset) = offset_str.parse::<u64>() {
                                        replica_offset_clone.store(offset, Ordering::SeqCst);
                                        ack_notify_clone.notify_waiters();
                                    }
                                }
                            }
                        }
                    }
                    let data = String::from_utf8_lossy(&buf[..n]);
                    eprintln!("Replica responded: {}", data);
                }
                Err(_) => break,
            }
        }
    });
}
