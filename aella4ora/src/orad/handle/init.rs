use oracle_common::{
    consts::PacketType,
    io::MySerialize,
    packets::{PacketContext, PacketData, PacketHeader, TNSPacket},
};
use tokio::io::AsyncWrite;

use crate::{
    debug,
    error::{Error, Result},
    orad::{
        conn::Connection,
        global_locks::PENDING_SHUTDOWN_USER_SID,
        handle::{ConnectionHandler, ConnectionPhase, connect::ConnectMessageHandler, refuse::RefuseHandler},
    },
    trace,
};

/// Init
#[derive(Debug, Default)]
pub struct InitConnectionHandler;

impl ConnectionHandler for InitConnectionHandler {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: TNSPacket,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        let shutdown_user_id = { *PENDING_SHUTDOWN_USER_SID.read() };
        if shutdown_user_id != 0 {
            // 12514
            return RefuseHandler::default().handle(conn, sid, ctx).await;
        }

        match packet.read_data(ctx)? {
            PacketData::Connect(connect_message) => {
                debug!(sid, "msg: {:?}", connect_message);
                // 响应Accept协议或者错误
                if log::log_enabled!(log::Level::Trace) {
                    trace!(sid, "connect message: {:?}", connect_message);
                }
                conn.with_client_tns_descriptor(&connect_message.connect_data.as_str());
            }
            PacketData::Data(data_message) => {
                debug!(sid, "msg: {:?}", data_message);
                // 只处理 TNS descriptor
                conn.with_client_tns_descriptor(&data_message.data.as_str());
            }
            x => {
                return Err(Error::ViolatedProtocolError {
                    expected: "`Connect Message`".to_string(),
                    actual: format!("{}", x),
                }
                .into());
            }
        }

        // 拆分为多个包了
        if conn.client_tns_descriptor().is_empty() {
            return Ok(ConnectionPhase::Init(self));
        } else {
            conn.client.reset();
        }

        // Response Resend Message
        let mut data = Vec::with_capacity(8);
        TNSPacket::new(PacketHeader::new(PacketType::Resend), None).serialize(&mut data);
        conn.write(&data).await?;

        Ok(ConnectionPhase::Connect(ConnectMessageHandler::default()))
    }
}
