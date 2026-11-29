use std::sync::Arc;

use tokio::sync::RwLock;

use crate::internal::{
    commands::CommandError, parser::Command, resp::Resp, server::ServerMetadata,
};
pub(super) async fn subscribe(
    command: &Command,
    _server_metadata: &Arc<RwLock<ServerMetadata>>,
) -> Result<Resp, CommandError> {
    let channel_name = command.arg(0)?;
    Ok(Resp::Array(vec![
        Resp::bulk("subscribe"),
        Resp::bulk(channel_name),
        Resp::Integer(1), // TODO:  to be changed....
    ]))
}
