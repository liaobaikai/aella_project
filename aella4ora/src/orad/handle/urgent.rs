use oracle_common::{
    consts::{MarkerType, PacketType},
    io::MySerialize,
    packets::{Message, PacketContext, PacketHeader, TNSPacket, marker::MarkerMessage},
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

// Request and Response:
// 22B: break + reset  -> 11B: reset
fn serialize_marker_message(marker_message: MarkerMessage, is_large_sdu: bool) -> Vec<u8> {
    let mut data = Vec::with_capacity(11);

    let mut buf = Vec::with_capacity(4);
    marker_message.serialize(&mut buf);

    let header = PacketHeader::with_flags(PacketType::Marker, 0, 32, is_large_sdu);
    TNSPacket::new(header, Some(buf)).serialize(&mut data);

    data
}

// 处理接收
#[derive(Debug, Default)]
pub struct UrgentHandler {
    last_marker_type: Option<MarkerType>,
}

impl UrgentHandler {
    pub async fn handle(
        mut self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        _ctx: PacketContext,
        marker_type: Option<MarkerType>,
    ) -> Result<ConnectionPhase> {
        debug!(
            sid,
            "msg: Urgent, last_marker_type: {:?}, marker_type: {:?}", self.last_marker_type, marker_type
        );

        // !
        match marker_type {
            Some(MarkerType::Break) | Some(MarkerType::Interrupt) => {
                self.last_marker_type = marker_type;
                // 处理break逻辑，比如中断前面的操作，现在什么都不处理
                return Ok(ConnectionPhase::Urgent(self));
            }
            Some(MarkerType::Reset) => {
                match self.last_marker_type {
                    Some(MarkerType::Break) => {
                        // 101 102 => 102
                        let mut data = Vec::with_capacity(11);
                        data.extend_from_slice(&serialize_marker_message(
                            MarkerMessage::new(MarkerType::Reset),
                            conn.is_large_sdu(),
                        ));
                        conn.write(&data).await?;
                    }
                    None => {
                        // OOB Check, 通过OobHandler处理
                        return Err(Error::ProtocolError);
                    }
                    _ => return Err(Error::ProtocolError),
                }
            }
            None => {
                // ! 传入这个符号
                // 不做任何处理
                return Ok(ConnectionPhase::Urgent(self));
            }
        }
        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

#[derive(Debug, Default)]
pub struct OobHandler {
    next_phase: Box<ConnectionPhase>,
}

impl OobHandler {
    pub fn new(next_phase: ConnectionPhase) -> Self {
        Self {
            next_phase: Box::new(next_phase),
        }
    }

    // Scene1: '!' (0x21): [33, 0, 0, 0, 10, 12, 32, 0, 0, 2, 0 ]
    // Scene2: [0, 0, 0, 10, 12, 32, 0, 0, 2, 0 ]
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: Message,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", packet);

        let marker_message = match packet {
            Message::Normal(p) => p.read_packet::<MarkerMessage>(ctx)?,
            Message::Urgent => {
                // A urgent flag: '!' (0x21)
                return Ok(ConnectionPhase::OoB(self));
            }
            Message::Stream(_) => {
                return Err(Error::ViolatedProtocolError {
                    expected: "`Marker Message`".to_string(),
                    actual: format!("Stream Message"),
                }
                .into());
            }
        };

        debug!(sid, "marker: {:?}", marker_message);

        if marker_message.is_reset() {
            let tns_control_type_reset_oob: u8 = 9;
            let mut buf = Vec::with_capacity(10);
            let message = TNSPacket::new(
                PacketHeader::with_length(PacketType::Control, 0, conn.is_large_sdu()),
                Some(vec![0, tns_control_type_reset_oob]),
            );
            debug!(sid, "rsp: {:?}", message);

            message.serialize(&mut buf);
            conn.write(&buf).await?;
            return Ok(*self.next_phase);
        }

        Err(Error::ViolatedProtocolError {
            expected: format!("Reset Marker"),
            actual: format!("{:?} Marker", *marker_message.marker_type),
        })
    }
}

// 处理响应
#[derive(Debug, Default)]
pub struct ResetHandler {
    next_phase: Box<ConnectionPhase>,
}

impl ResetHandler {
    pub fn new(next_phase: ConnectionPhase) -> Self {
        Self {
            next_phase: Box::new(next_phase),
        }
    }

    pub async fn handle(self, conn: &mut Connection<impl AsyncWrite + Unpin>, sid: u32) -> Result<ConnectionPhase> {
        // 101 102
        let mut data = Vec::with_capacity(22);
        data.extend_from_slice(&serialize_marker_message(
            MarkerMessage::new(MarkerType::Break),
            conn.is_large_sdu(),
        ));
        data.extend_from_slice(&serialize_marker_message(
            MarkerMessage::new(MarkerType::Reset),
            conn.is_large_sdu(),
        ));

        conn.write(&data).await?;
        debug!(sid, "Reset...");

        Ok(*self.next_phase)
    }
}

// #[derive(Debug, Default)]
// pub struct ResetHandler {
//     // OOB check
//     pub oob_check: bool,
//     pub next_phase: Box<ConnectionPhase>,
// }

// impl ResetHandler {
//     pub fn new(next_phase: ConnectionPhase) -> Self {
//         Self {
//             oob_check: false,
//             next_phase: Box::new(next_phase),
//         }
//     }

//     pub async fn handle(
//         self,
//         conn: &mut Connection<impl AsyncWrite + Unpin>,
//         sid: u32,
//         packet: TNSPacket,
//         ctx: PacketContext,
//     ) -> Result<ConnectionPhase> {

//         if let Some(marker) = self.send_marker {

//         if marker_message.is_reset() {
//             // OOB check
//              else if conn.urgent {
//                 // Send Error
//                 let oer = ErrorMessageThick::new(ctx, 1013, b"ORA-01013: user requested cancel of current operation\n", 0, 0);
//                 let mut buf = Vec::with_capacity(256);
//                 oer.serialize(&mut buf);
//                 conn.write_data_message(&buf).await?;
//                 conn.urgent = false;

//                 info!(sid, "Urgent reset");
//                 // !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
//                 // 未处理完成
//                 // !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
//             } else {
//                 info!(sid, "Normal reset");
//             }
//         } else if marker_message.is_break() {
//             info!(sid, "Urgent break");
//             return Err(crate::error::Error::Eof);
//         } else {
//             info!(sid, "Urgent interrupt");
//             return Err(crate::error::Error::Interrupt);
//         }

//     }
// }
