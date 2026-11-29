use std::sync::Arc;

use tokio::sync::RwLock;

use crate::internal::{
    commands::CommandError, parser::Command, resp::Resp, server::ServerMetadata, server_info,
};

pub(super) async fn info(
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

pub(super) async fn config(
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
