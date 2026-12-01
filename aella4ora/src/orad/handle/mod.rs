use std::fmt::{Debug, Display};

use oracle_common::{
    consts::{FunctionCode, PacketType},
    io::MySerialize,
    packets::{
        Message, PacketContext, TNSPacket,
        data::{
            DataMessage,
            function::{FunctionMessage, auth::AuthMessage, rfs::RFSMessage},
            param::ParameterMessage,
            piggyback::PiggybackMessage,
            rfx::{ParameterRFXMessage, RfxMode},
        },
        marker::MarkerMessage,
    },
};
use tokio::io::AsyncWrite;

use crate::{
    debug, err,
    error::{Error, Result},
    orad::{
        conn::Connection,
        handle::{
            auth::{AuthenticationHandler, GetSesskeyHandler},
            connect::ConnectMessageHandler,
            data::CoordinateDataHandler,
            error::ErrorHandler,
            function::CoordinateFunctionHandler,
            init::InitConnectionHandler,
            proto_neg::{AnoMessageHandler, DataTypesHandler, SetProtocolHandler},
            rfs::RFSStreamHandler,
            urgent::{OobHandler, ResetHandler, UrgentHandler},
        },
    },
};

pub mod auth;
pub mod connect;
pub mod data;
pub mod error;
pub mod execute;
pub mod function;
pub mod init;
pub mod iov;
pub mod piggyback;
pub mod proto_neg;
pub mod refuse;
pub mod rfs;
pub mod urgent;

#[derive(Debug)]
pub enum ConnectionPhase {
    // ======= Connection Phase =======
    // 初始化阶段
    Init(InitConnectionHandler),
    // 客户端连接阶段 -> Accept
    Connect(ConnectMessageHandler),
    // OOB
    OoB(OobHandler),
    // 协议协商阶段
    ProtoNeg(ProtocolNegotiation),
    // 认证阶段
    Auth(Authentication),

    // ======= Command Phase =======
    // 命令阶段
    Data(CoordinateDataHandler),
    //
    RFS(RFSStreamHandler),
    // 错误消息
    Error(ErrorHandler),
    // 拒绝消息
    // Refuse(RefuseHandler),

    // Urgent
    Urgent(UrgentHandler),
}

impl Default for ConnectionPhase {
    fn default() -> Self {
        Self::Init(InitConnectionHandler::default())
    }
}

impl Display for ConnectionPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = match self {
            Self::Init(_) => "INIT",
            Self::Connect(_) => "CONNECT",
            Self::OoB(_) => "OOB",
            Self::ProtoNeg(value) => match value {
                ProtocolNegotiation::ANO(_) => "ANO",
                ProtocolNegotiation::TTIPRO(_) => "TTIPRO",
                ProtocolNegotiation::TTIDTY(_) => "TTIDTY",
            },
            Self::Auth(value) => match value {
                Authentication::OSESSKEY(_) => "OSESSKEY",
                Authentication::OAUTH(_) => "OAUTH",
            },
            Self::Data(_) => "DATA",
            // Self::DD(_) => "DD",
            Self::RFS(h) => match *h.stream_phase() {
                rfs::StreamPhase::DataDescribe => "RFS(DD)",
                rfs::StreamPhase::DataOffset => "RFS(OFFSET)",
                rfs::StreamPhase::DataAttrs => "RFS(ATTR)",
                rfs::StreamPhase::Data => "RFS(DATA)",
            },
            Self::Error(_) => "Error",
            Self::Urgent(_) => "Urgent",
            // Self::Refuse(_) => "Refuse",
        };
        write!(f, "{}", text)
    }
}

impl ConnectionPhase {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: Message,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        match self {
            Self::Data(h) => match packet {
                Message::Normal(packet) => {
                    if *packet.header.packet_type == PacketType::Marker {
                        // 跳转到
                        let marker_message = packet.read_packet::<MarkerMessage>(ctx)?;
                        return UrgentHandler::default()
                            .handle(conn, sid, ctx, Some(marker_message.marker_type.0))
                            .await;
                    }

                    let packet = match packet.read_packet::<DataMessage>(ctx) {
                        Ok(p) => p,
                        Err(e) => {
                            err!(sid, "TNSPacket: {:?}", packet);
                            return Err(e.into());
                        }
                    };
                    h.handle(conn, sid, packet, ctx).await
                }
                Message::Urgent => UrgentHandler::default().handle(conn, sid, ctx, None).await,
                _ => Err(Error::ProtocolError),
            },
            Self::OoB(h) => h.handle(conn, sid, packet, ctx).await,
            Self::RFS(h) => match packet {
                Message::Stream(stream) => h.handle(conn, sid, stream, ctx).await,
                _ => Err(Error::ProtocolError),
            },
            Self::Urgent(h) => match packet {
                Message::Normal(packet) => {
                    if *packet.header.packet_type == PacketType::Marker {
                        let marker_message = packet.read_packet::<MarkerMessage>(ctx)?;
                        return h.handle(conn, sid, ctx, Some(marker_message.marker_type.0)).await;
                    } else {
                        Err(Error::ProtocolError)
                    }
                }
                Message::Urgent => Err(Error::ProtocolError),
                _ => Err(Error::ProtocolError),
            },
            _ => match packet {
                Message::Normal(packet) => match self {
                    Self::Init(h) => h.handle(conn, sid, packet, ctx).await,
                    Self::Connect(h) => h.handle(conn, sid, packet, ctx).await,
                    Self::ProtoNeg(h) => {
                        let packet = packet.read_packet::<DataMessage>(ctx)?;
                        h.handle(conn, sid, packet, ctx).await
                    }
                    Self::Auth(h) => {
                        let data_message = packet.read_packet::<DataMessage>(ctx)?;
                        let packet = data_message.read_packet::<FunctionMessage>(ctx)?;
                        h.handle(conn, sid, packet, ctx).await
                    }
                    Self::Error(h) => h.handle(conn, sid, ctx).await,
                    // Self::Refuse(h) => h.handle(conn, sid, ctx).await,
                    _ => Err(Error::ProtocolError),
                },
                _ => Err(Error::ProtocolError),
            },
        }
    }
}

#[derive(Debug)]
pub enum ProtocolNegotiation {
    // ANO阶段
    ANO(AnoMessageHandler),
    // TTIPRO阶段，协商 基础协议
    TTIPRO(SetProtocolHandler),
    // TTIDTY阶段，协商 data_types
    TTIDTY(DataTypesHandler),
}

impl ProtocolNegotiation {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: DataMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        match self {
            Self::ANO(h) => h.handle(conn, sid, packet, ctx).await,
            Self::TTIPRO(h) => h.handle(conn, sid, packet, ctx).await,
            Self::TTIDTY(h) => h.handle(conn, sid, packet, ctx).await,
        }
    }
}

#[derive(Debug)]
pub enum Authentication {
    // OSESSKEY阶段，获取 session_key，准备认证
    OSESSKEY(GetSesskeyHandler),
    // OAUTH阶段，认证密钥
    OAUTH(AuthenticationHandler),
}

impl Authentication {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: FunctionMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        match self {
            Self::OSESSKEY(h) => {
                if *packet.function_code == FunctionCode::AuthPhaseOne {
                    let auth_message = packet.read_packet::<AuthMessage>(ctx)?;
                    return h.handle(conn, sid, auth_message, ctx).await;
                }
            }
            Self::OAUTH(h) => {
                if *packet.function_code == FunctionCode::AuthPhaseTwo {
                    let auth_message = packet.read_packet::<AuthMessage>(ctx)?;
                    return h.handle(conn, sid, auth_message, ctx).await;
                }
            }
        }
        CoordinateFunctionHandler::default().handle(conn, sid, packet, ctx).await
    }
}

pub trait ConnectionHandler: Debug {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: TNSPacket,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase>;
}

pub trait DataHandler: Debug {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: DataMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase>;
}

pub trait FunctionHandler: Debug {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: FunctionMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase>;
}

pub trait PiggybackHandler: Debug {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: PiggybackMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase>;
}

pub trait RFSHandler: Debug {
    //
    fn build_response_message<'a>(
        &self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        message: &RFSMessage<'a>,
        ctx: PacketContext,
        mode: RfxMode<'a>,
    ) -> ParameterRFXMessage<'a>;

    async fn response(
        &self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: &RFSMessage<'_>,
        ctx: PacketContext,
        mode: RfxMode<'_>,
    ) -> Result<()> {
        let response_message = ParameterMessage::RFS(self.build_response_message(conn, message, ctx, mode));

        debug!(sid, "rsp: {:?}", response_message);
        let mut data = Vec::with_capacity(1024);
        response_message.serialize(&mut data);
        conn.write_data_message(&data).await
    }

    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: RFSMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase>;
}

// 响应错误消息
pub async fn response_error(err_code: u32, conn: &mut Connection<impl AsyncWrite + Unpin>, sid: u32) -> Result<ConnectionPhase> {
    // Send RESET
    ResetHandler::new(ConnectionPhase::Error(ErrorHandler::new(err_code)))
        .handle(conn, sid)
        .await
}
