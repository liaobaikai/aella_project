use base64::Engine;
use oracle_common::{
    consts::{PacketType, ProtoVersion},
    flags::{AcceptFlags, ServiceOptions},
    io::MySerialize,
    packets::{PacketContext, PacketData, PacketHeader, TNSPacket, accept::AcceptMessage},
    tns::TnsParser,
};
use tokio::io::AsyncWrite;

use crate::{
    debug, error::{Error, Result}, info, orad::{
        conn::Connection, global_locks::PENDING_SHUTDOWN_USER_SID, handle::{ConnectionHandler, ConnectionPhase, proto_neg::AnoMessageHandler, urgent::OobHandler}, param::{sys_inst_vars, sysvars},
    }, warn,
};

#[derive(Debug, Default)]
pub struct ConnectMessageHandler;

impl ConnectionHandler for ConnectMessageHandler {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: TNSPacket,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        match packet.read_data(ctx)? {
            PacketData::Connect(connect_message) => {
                debug!(sid, "msg: {:?}", connect_message);

                conn.client.connect_flags_1 = connect_message.connect_flags_1.map(|v| *v);
                conn.client.connect_flags_2 = connect_message.connect_flags_2.map(|v| *v);

                conn.client.version_desired = *connect_message.version_desired;
                conn.client.version_minimum = *connect_message.version_minimum;
                conn.client.sdu = *connect_message.sdu;
                conn.client.tdu = *connect_message.tdu;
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
            return Ok(ConnectionPhase::Connect(self));
        }

        let mut parser = TnsParser::new(&conn.client_tns_descriptor());
        let result = parser.parse().map_err(|e| Error::TNSConnectDescriptorParseFailed(e))?;
        let service_name = result
            .get("DESCRIPTION")
            .and_then(|v| v.as_map())
            .and_then(|m| m.get("CONNECT_DATA"))
            .and_then(|v| v.as_map())
            .and_then(|m| m.get("SERVICE_NAME"))
            .and_then(|v| v.as_str());
        let service_name = service_name.unwrap_or_default();
        // 根据service_name获取dgid
        let dgid = sysvars().dgid(service_name);
        if dgid == 0 {
            let Some(_inst_dgid) = sys_inst_vars(service_name).and_then(|var| var.dgid()) else {
                conn.write_refuse_message().await?;
                return Err(Error::UnknownService {
                    service_name: service_name.to_string(),
                    port: sysvars().port(),
                }
                .into());
            };
        }
        conn.client.service_name.push_str(service_name);
        conn.with_dgid(dgid);

        // Timezone
        match sys_inst_vars(&service_name) {
            Some(var) => match var.time_zone() {
                Err(e) => {
                    // 转换错误
                    warn!(sid, "{}, Using TZ=Asia/Shanghai (Default), instance: {}", e, service_name);
                }
                Ok(tz) => {
                    conn.client.tz = tz;
                }
            },
            None => {
                // 不存在对应的参数信息
                info!(sid, "Using TZ=Asia/Shanghai (Default), instance: {}", service_name);
            }
        };

        if { *PENDING_SHUTDOWN_USER_SID.read() } != 0 {
            conn.write_refuse_message().await?;
            // ORA-01033
            return Err(Error::ShutdownInProgress.into());
        }

        let cid = result
            .get("DESCRIPTION")
            .and_then(|v| v.as_map())
            .and_then(|m| m.get("CONNECT_DATA"))
            .and_then(|v| v.as_map())
            .and_then(|m| m.get("CID"))
            .and_then(|v| v.as_map());

        let cid_program = cid.and_then(|m| m.get("PROGRAM")).and_then(|v| v.as_str());
        let cid_host = cid.and_then(|m| m.get("HOST")).and_then(|v| v.as_str());
        let cid_user = cid.and_then(|m| m.get("USER")).and_then(|v| v.as_str());

        let connection_id = base64::prelude::BASE64_STANDARD.encode(conn.connection_id());
        info!(
            sid,
            "Connecting to service name: {}, from: {}@{}, connection_id: {}",
            service_name,
            cid_user.unwrap_or_default(),
            cid_host.unwrap_or_default(),
            connection_id
        );
        // Windows: c:\app\administrator\product\11.1.0\db_1\bin\ORACLE.EXE
        // Windows需要特殊处理，不能直接保留主库的路径
        if let Some(s_cid_program) = cid_program {
            if s_cid_program.ends_with("ORACLE.EXE") {
                conn.with_client_cid_program("ORACLE.EXE");
            } else if s_cid_program.ends_with("sqlplus.exe") {
                conn.with_client_cid_program("sqlplus.exe");
            } else {
                conn.with_client_cid_program(s_cid_program);
            }
        }

        let service_options = if conn.client_version() >= Some(ProtoVersion::VERSION_18C) {
            // ServiceOptions::all().bits() | 0x0040 | 0x0100 | 0x0200 | 0x0800
            ServiceOptions::GSO_DONT_CARE   // 1
                | ServiceOptions::ATTENTION_PROCESSING // 0x0040
                | ServiceOptions::GSO_CAN_RECV_ATTENTION  // 0x0400
                | ServiceOptions::DONT_CARE_2  // 0x0100
                | ServiceOptions::DONT_CARE_1  // 0x0200
                | ServiceOptions::FULL_DUPLEX // 0x0800
        } else {
            // ServiceOptions::all().bits() | 0x0040 | 0x0800
            ServiceOptions::GSO_DONT_CARE   // 1
                | ServiceOptions::ATTENTION_PROCESSING // 0x0040
                | ServiceOptions::GSO_CAN_RECV_ATTENTION  // 0x0400
                | ServiceOptions::FULL_DUPLEX // 0x0800
        };

        let accept_message = AcceptMessage::new(
            conn.client.version_desired,
            conn.client.sdu,
            conn.client.tdu,
            service_options,
            *conn.connection_id(),
        );

        debug!(sid, "msg: {:?}", accept_message);

        let mut data = Vec::with_capacity(256);
        accept_message.serialize(&mut data);

        // 组装成一个标准的TNS包
        let mut accept_data = Vec::with_capacity(266);
        TNSPacket::new(PacketHeader::new(PacketType::Accept), Some(data)).serialize(&mut accept_data);

        conn.write(&accept_data).await?;

        // 客户端版本协议
        let version = ProtoVersion::try_from(conn.client.version_desired).map_err(|_| Error::ViolatedProtocolError {
            expected: "version desired >= 313(10G)".to_string(),
            actual: format!("version desired = {}", conn.client.version_desired),
        })?;
        conn.with_client_version(version);

        let next_phase = ConnectionPhase::ProtoNeg(crate::orad::handle::ProtocolNegotiation::ANO(AnoMessageHandler::default()));

        if let Some(connect_flags_2) = conn.client.connect_flags_2
            && connect_flags_2 & AcceptFlags::CHECK_OOB.bits() != 0
        {
            // OOB
            conn.reader.urgent = true;
            return Ok(ConnectionPhase::OoB(OobHandler::new(next_phase)));
        }

        Ok(next_phase)
    }
}
