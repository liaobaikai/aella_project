use oracle_common::{
    consts::{PacketType, SQLType},
    io::MySerialize,
    packets::{PacketContext, PacketHeader, TNSPacket, data::error::ErrorMessage, refuse::RefuseMessage},
};
use tokio::io::AsyncWrite;

use crate::{
    debug,
    error::{Error, Result},
    orad::{
        conn::Connection,
        handle::{ConnectionPhase, data::CoordinateDataHandler},
    },
};

// fn error_message(error_code: u32) -> &'static str {
//     match error_code {
//         01017 => "ALA-01017: invalid username/password; logon denied\n",
//         01013 => "ALA-01013: user requested cancel of current operation\n",
//         12560 => "ALA-12560: protocol adapter error\n",
//         1403 => "ALA-01403: no data found\n",
//         907 => "ALA-00907: missing right parenthesis\n",
//         17401 => "ALA-17401: violated protocol\n",
//         _ => "ALA-00000: unknown error\n",
//     }
// }

#[derive(Debug, Default)]
pub struct ErrorHandler {
    error_code: u32,
}

impl ErrorHandler {
    pub fn new(error_code: u32) -> Self {
        Self { error_code }
    }

    pub async fn handle(self, conn: &mut Connection<impl AsyncWrite + Unpin>, sid: u32, ctx: PacketContext) -> Result<ConnectionPhase> {
        // 其他错误
        if self.error_code == 0 {
            let mut buf = Vec::with_capacity(128);
            let packet = RefuseMessage::default();
            debug!(sid, "msg: {:?}", packet);
            let mut data = Vec::with_capacity(128);
            packet.serialize(&mut data);
            let tns_packet = TNSPacket::new(PacketHeader::with_length(PacketType::Refuse, 0, conn.is_large_sdu()), Some(data));
            tns_packet.serialize(&mut buf);
            conn.write(&buf).await?;
            return Err(Error::Eof);
        }

        let mut buf = Vec::with_capacity(512);
        let oer = ErrorMessage::new(
            ctx,
            self.error_code,
            b"ALA-00000: unknown error\n", // 错误码对应的消息，完全由oracle客户端解决
            conn.next_seq(),
            conn.next_seq() as u8 + 1,
            SQLType::Undefined,
        );
        debug!(sid, "msg: {:?}", oer);
        oer.serialize(&mut buf);
        conn.write_data_message(&buf).await?;

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

