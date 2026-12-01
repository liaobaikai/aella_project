use std::str::SplitAsciiWhitespace;

use oracle_common::{
    io::MySerialize,
    packets::{
        PacketContext,
        data::{function::ExecuteMessage, param::ParameterMessage},
    },
};
use tokio::io::AsyncWrite;

use crate::{
    debug,
    error::Result,
    info,
    orad::{
        conn::Connection,
        global_locks::AELLA_CONNECTION_TOKEN,
        handle::{
            ConnectionPhase, data::CoordinateDataHandler, execute::to_uppercase, response_error,
        },
    },
};

#[derive(Debug, Default)]
pub struct AlterDatabaseHandler;

impl AlterDatabaseHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: ExecuteMessage<'_>,
        mut it: SplitAsciiWhitespace<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message.sql);

        match it.next() {
            Some("DISMOUNT") => {
                // ALTER DATABASE DISMOUNT
                info!(sid, "ALTER DATABASE DISMOUNT");
                let response_message = ParameterMessage::with_exec(ctx);
                debug!(sid, "rsp: {:?}", response_message);
                let mut buf = Vec::with_capacity(512);
                response_message.serialize(&mut buf);
                conn.write_data_message(&buf).await?;
                //
                return Ok(ConnectionPhase::Data(CoordinateDataHandler::default()));
            }
            Some("CLOSE") => match it.next() {
                Some("NORMAL") => {
                    // ALTER DATABASE CLOSE NORMAL
                    info!(sid, "ALTER DATABASE CLOSE NORMAL");
                    let connection_tokens = { AELLA_CONNECTION_TOKEN.read().clone() };
                    let mut closed_count = 0;
                    for (other_sid, token) in connection_tokens {
                        if other_sid == sid {
                            continue;
                        }
                        closed_count += 1;
                        token.cancel();
                    }
                    info!(sid, "Closing {} connections", closed_count);

                    let response_message = ParameterMessage::with_exec(ctx);
                    debug!(sid, "rsp: {:?}", response_message);
                    let mut buf = Vec::with_capacity(512);
                    response_message.serialize(&mut buf);
                    conn.write_data_message(&buf).await?;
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

        response_error(900, conn, sid).await
    }
}

#[derive(Debug, Default)]
pub struct AlterUserHandler;

impl AlterUserHandler {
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
                        // alter user xx identified by xxxxx;
                        // alter user xx identified by "xxxxx";
                        // alter user xx identified by 'xxxxx';  ORA-00988

                        let password = if password.starts_with('"') && password.ends_with('"') {
                            &password[1..password.len() - 1]
                        } else if password.starts_with('\'') && password.ends_with('\'') {
                            return response_error(988, conn, sid).await;
                        } else {
                            password
                        };

                        debug!(sid, "alter_username={}, password={}", username, password);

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
