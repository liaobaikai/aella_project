use oracle_common::{
    io::MySerialize,
    packets::{
        PacketContext,
        data::{
            DataMessage,
            ano::AnoMessage,
            data_types::{DataTypesMessage, DtyResponseMessage},
            set_proto::SetProtoMessage,
        },
    },
};
use tokio::io::AsyncWrite;

use crate::{
    debug,
    error::Result,
    info,
    orad::{
        conn::Connection,
        handle::{DataHandler, auth::GetSesskeyHandler},
    },
};

#[derive(Debug, Default)]
pub struct AnoMessageHandler;

impl DataHandler for AnoMessageHandler {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: DataMessage<'_>,
        ctx: PacketContext,
    ) -> Result<super::ConnectionPhase> {
        let ano_message = packet.read_packet::<AnoMessage>(ctx)?;

        let version = ano_message.service_supervisor.version.to_be_bytes();
        info!(
            sid,
            "{} version: {}.{}.{}.{}",
            conn.client.cid_program.to_uppercase(),
            version[0] as u8,
            (version[1] & 0xF0) >> 4,
            (version[2] & 0xF0) >> 4,
            (version[2] & 0x0F)
        );

        debug!(sid, "msg: {:?}", ano_message);
        conn.client.ano_version = ano_message.service_supervisor.version;

        let ano_response_message = AnoMessage::with_version(ano_message.service_supervisor.version);
        debug!(sid, "rsp: {:?}", ano_response_message);

        // TNSPacket -> DataMessage -> AnoMessage
        let mut buf = Vec::with_capacity(256);
        ano_response_message.serialize(&mut buf);
        conn.write_data_message(&buf).await?;

        Ok(super::ConnectionPhase::ProtoNeg(super::ProtocolNegotiation::TTIPRO(
            SetProtocolHandler::default(),
        )))
    }
}

#[derive(Debug, Default)]
pub struct SetProtocolHandler;

impl DataHandler for SetProtocolHandler {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: DataMessage<'_>,
        ctx: PacketContext,
    ) -> Result<super::ConnectionPhase> {
        let setproto_message = packet.read_packet::<SetProtoMessage>(ctx)?;
        debug!(sid, "msg: {:?}", setproto_message);
        info!(
            sid,
            "{} port_string: {}",
            conn.client.cid_program.to_uppercase(),
            setproto_message.port_string.as_str()
        );
        conn.with_port_string(&setproto_message.port_string.as_str());

        if conn.client.bit_width == 32 {
            // 明确不支持32位
            // 1. win   11.1  client: OAUTH auth_password解密失败,原因未明
            // 2. win   21.23 client: OSESSKEY 后客户端无响应,原因未明
            // 3. linux 21.23 client: OSESSKEY 后客户端无响应,原因未明
            // return ResetHandler::new(ConnectionPhase::Error(ErrorHandler::new(0000)))
            //     .handle(conn, sid)
            //     .await;
            // return Err(Error::Eof);
        }

        // 协商port_string版本，如果一样，就走 Thick协议，否则走 Thin 协议。
        let setproto_response_message = SetProtoMessage::new(
            conn.ttc_version(),
            conn.client.ano_version,
            conn.server_charset(),
            &setproto_message.port_string.0,
        );
        debug!(sid, "rsp: {:?}", setproto_response_message);

        // TNSPacket -> DataMessage -> SetProtoMessage
        let mut buf = Vec::with_capacity(256);
        setproto_response_message.serialize(&mut buf);
        conn.write_data_message(&buf).await?;

        Ok(super::ConnectionPhase::ProtoNeg(super::ProtocolNegotiation::TTIDTY(
            DataTypesHandler::default(),
        )))
    }
}

#[derive(Debug, Default)]
pub struct DataTypesHandler {
    dty_message: Option<DataTypesMessage>,
}

impl DataHandler for DataTypesHandler {
    async fn handle(
        mut self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: DataMessage<'_>,
        ctx: PacketContext,
    ) -> Result<super::ConnectionPhase> {
        // 多个包？
        let dty_message = if let Some(mut msg) = self.dty_message {
            msg.checked_eat_next(packet.data())?;
            msg
        } else {
            //
            let msg = packet.read_packet::<DataTypesMessage>(ctx)?;
            conn.client.charset = Some(*msg.client_charset_in);
            conn.client.compile_caps = Some(msg.compile_caps);
            conn.client.runtime_caps = Some(msg.runtime_caps);
            conn.client.timezone = msg.timezone;
            msg
        };

        debug!(sid, "msg: {:?}", dty_message);
        if !dty_message.is_end() {
            self.dty_message = Some(dty_message);
            return Ok(super::ConnectionPhase::ProtoNeg(super::ProtocolNegotiation::TTIDTY(self)));
        }

        conn.client.is_thick_proto = dty_message.is_thick_proto;

        let (field_version, ccaps_ub2_dty) = conn
            .client
            .compile_caps
            .and_then(|c| Some((*c.field_version, c.ub2_dty == 1)))
            .unwrap_or_default();

        // 如果是多个包，则按多个包响应
        for (index, data_type_reps) in dty_message.raw.iter().enumerate() {
            let mut buf = Vec::with_capacity(2048);
            let dty = if index == 0 {
                DtyResponseMessage::new(conn.client.timezone, field_version, data_type_reps, ccaps_ub2_dty)
            } else {
                DtyResponseMessage::with_raw2(data_type_reps, ccaps_ub2_dty)
            };
            debug!(sid, "rsp: {:?}", dty);
            dty.serialize(&mut buf);
            conn.write_data_message(&buf).await?;
        }

        // Scenes:
        // scene1: TTIDTY->OSESSKEY
        // scene2: TTIDTY->OVERSION
        Ok(super::ConnectionPhase::Auth(super::Authentication::OSESSKEY(
            GetSesskeyHandler::default(),
        )))
    }
}
