use std::str::SplitAsciiWhitespace;

use oracle_common::packets::{PacketContext, data::function::ExecuteMessage};
use tokio::io::AsyncWrite;

use crate::{
    debug, error::Result, orad::{
        conn::Connection, handle::{ConnectionPhase, data::CoordinateDataHandler, execute::to_uppercase, response_error},
    },
};

#[derive(Debug, Default)]
pub struct CreateUserHandler;

impl CreateUserHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: ExecuteMessage<'_>,
        mut it: SplitAsciiWhitespace<'_>,
        _ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message.sql);

        if let Some(username) = to_uppercase(it.next()) {
            match (to_uppercase(it.next()).as_deref(), to_uppercase(it.next()).as_deref()) {
                (Some("IDENTIFIED"), Some("BY")) => match it.next() {
                    Some(password) => {
                        // create user xx identified by xxxxx;
                        // create user xx identified by "xxxxx";
                        // create user xx identified by 'xxxxx';  ORA-00988

                        let password = if password.starts_with('"') && password.ends_with('"') {
                            &password[1..password.len() - 1]
                        } else if password.starts_with('\'') && password.ends_with('\'') {
                            return response_error(988, conn, sid).await;
                        } else {
                            password
                        };

                        debug!(sid, "create_username={}, password={}", username, password);

                        //
                        return Ok(ConnectionPhase::Data(CoordinateDataHandler::default()));
                    }
                    _ => {
                        // Todo
                    }
                },
                _ => {
                    // Todo
                }
            }
        }

        response_error(900, conn, sid).await
    }
}
