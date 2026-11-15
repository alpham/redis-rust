use crate::internal::resp::Resp;
use crate::internal::server::ServerMetadata;
use crate::Error;
use std::sync::atomic::Ordering;

pub fn get_server_info(
    server_metadata: &ServerMetadata,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let repl_offset = server_metadata.master_repl_offset.load(Ordering::SeqCst);
    let mut response = vec![
        format!("master_replid:{}", server_metadata.master_replid),
        format!("master_repl_offset:{}", repl_offset),
    ];

    response.push(format!("role:{}", server_metadata.role));
    let rtn = response.join(" ");
    Ok(Resp::bulk(rtn).encode())
}
