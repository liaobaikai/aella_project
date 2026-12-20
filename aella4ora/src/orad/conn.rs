use std::{net::SocketAddr, time::Duration};

use bytes::BytesMut;
use chrono::FixedOffset;
use oracle_common::{
    consts::{Charset, DatabaseShutdownMode, PacketType, PortString, ProtoVersion},
    flags::Encoding,
    io::MySerialize,
    packets::{
        Message, PacketContext, PacketHeader, TNSPacket,
        capabilities::{CompileCaps, RuntimeCaps},
        data::{DataMessage, function::rfs::RFSMod},
        refuse::RefuseMessage,
    },
};
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::{
    debug, err,
    error::{Error, Result},
    orad::{
        handle::{ConnectionPhase, error::ErrorHandler, refuse::RefuseHandler, urgent::ResetHandler},
        io::{reader::MessageReader, writer::FileWriter},
        param::TimeZoneSpec,
        sess::Session,
    },
    trace,
};

/// SELECT dbms_utility.port_string FROM dual;
#[allow(unused)]
const PORT_STRING_X32: [&str; 2] = ["IBMPC/WIN_NT", "Linuxi386/Linux"];
const PORT_STRING_X64: [&str; 5] = ["IBMPC/WIN_NT64", "x86_64/Linux", "MACOSX_x86_64/OSX", "IBM AIX64/", "IA64/HPUX"];

// Connection
// + -- ConnectionInner(ServerInfo)
// + -- ClientInfo
// + -- Session

#[derive(Debug)]
pub struct ClientInfo {
    #[allow(unused)]
    pub addr: SocketAddr,

    // 0x0B200000..0x0B200400  // 11.2.0.0 - 11.2.0.4
    // 0x0C100000..0x0C100200  // 12.1.0.0 - 12.1.0.2
    // 0x0C200000..0x0C200100  // 12.2.0.0 - 12.2.0.1
    // 0x12000000..0x120E0000  // 18.0.0.0 - 18.14.0.0
    // 0x13000000..0x131C0000  // 19.0.0.0 - 19.28.0.0
    // 0x15000000..0x15080000  // 21.0.0.0 - 21.8.0.0
    // 0x17000000..0x171A0000  // 23.0.0.0
    // 通过ANO包获取
    pub ano_version: u32, //

    pub encoding: Option<Encoding>,
    pub version: Option<ProtoVersion>,

    pub is_thick_proto: bool,
    pub compile_caps: Option<CompileCaps>,
    pub runtime_caps: Option<RuntimeCaps>,

    pub version_desired: u16,
    pub version_minimum: u16,
    pub sdu: u32,
    pub tdu: u32,

    pub connect_flags_1: Option<u32>,
    // CHECK_OOB
    pub connect_flags_2: Option<u32>,

    pub tns_descriptor: String,

    // PROGRAM是在 TNS Descriptor 解析出来的，直接保存避免重复解析
    pub cid_program: String,
    // 请求哪个服务名
    pub service_name: String,

    // 平台信息
    pub port_string: PortString,

    pub charset: Option<Charset>,
    pub timezone: Option<FixedOffset>,

    // processor bit width: 32bit, 64bit, 128bit
    pub bit_width: u8,

    pub tz: TimeZoneSpec,

    pub pid: u32,
}

impl ClientInfo {
    fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            ano_version: 0, //
            encoding: None,
            version: None,
            version_desired: 0,
            version_minimum: 0,
            is_thick_proto: true,
            compile_caps: None,
            runtime_caps: None,
            sdu: 0,
            tdu: 0,
            connect_flags_1: None,
            connect_flags_2: None,
            tns_descriptor: String::new(),
            cid_program: String::new(),
            service_name: String::new(),
            port_string: PortString::default(),
            timezone: None,
            charset: None,
            bit_width: 64, // 64bit
            tz: TimeZoneSpec::default(),
            pid: 0,
        }
    }

    pub fn reset(&mut self) {
        self.ano_version = 0;
        self.encoding = None;
        self.version = None;
        self.version_desired = 0;
        self.version_minimum = 0;
        self.is_thick_proto = true;
        self.compile_caps = None;
        self.runtime_caps = None;
        self.sdu = 0;
        self.tdu = 0;
        self.connect_flags_1 = None;
        self.connect_flags_2 = None;
        self.tns_descriptor.clear();
        self.cid_program.clear();
        self.service_name.clear();
    }
}

#[derive(Debug)]
pub struct ConnectionInner {
    dgid: u32,
    // server compile capabilities
    server_compile_caps: CompileCaps,
    // server runtime capabilities
    server_runtime_caps: RuntimeCaps,
    // large session data unit?
    large_sdu: bool,
    ttc_version: u8,
    server_charset: Charset,
    // port_string: PortString,
}

impl ConnectionInner {
    fn new() -> Self {
        Self {
            dgid: 0,
            // 默认为19c
            server_compile_caps: CompileCaps::new(0x13000000),
            server_runtime_caps: RuntimeCaps::new(0x13000000),
            large_sdu: false,
            ttc_version: 6,
            server_charset: Charset::US7ASCII,
            // port_string: PortString::default(),
        }
    }
}

#[derive(Debug)]
pub struct Connection<T: AsyncWrite + Unpin> {
    // 消息序列号
    seq: u16,

    inner: ConnectionInner,
    pub client: ClientInfo,

    // 缓冲区
    pub buffer: BytesMut,
    // 缓冲区最大内存占用，超过报错，为用户配置参数conn_buf_init_size的10倍
    max_buf_init_size: usize,

    // Connection ID(UUID)
    conn_id: [u8; 16],
    // 在哪个阶段
    phase: Option<ConnectionPhase>,
    // 协议解析器
    pub reader: MessageReader,
    //
    net_write_half: T,

    // 只有在认证阶段开始，才创建会话
    pub session: Option<Session>,
    // session_id在创建线程的时候就已经有
    session_id: u32,

    // Log Stream
    writer: Option<FileWriter>,

    // 是否已切换至RFS模式下
    pub rfs_mode: Option<RFSMod>,
    // 当前是否为二进制流
    pub rfs_stream_mode: bool,
    // 基础消息的长度
    pub rfs_message_len: Option<usize>,
    // 缓冲区大小
    pub rfs_buffer_len: Option<usize>,

    // 是否关闭，after CloseCursorsMessage
    pub is_close_cursors: bool,
    pub shutdown_mode: Option<DatabaseShutdownMode>,
}

impl<T: AsyncWrite + Unpin> Connection<T> {
    pub fn new(conn_buf_init_size: usize, session_id: u32, addr: SocketAddr, net_write_half: T) -> Self {
        Self {
            seq: 0,
            inner: ConnectionInner::new(),
            client: ClientInfo::new(addr),
            buffer: BytesMut::with_capacity(conn_buf_init_size), // 1MB
            session: None,
            session_id,
            conn_id: *uuid::Uuid::new_v4().as_bytes(),
            phase: Some(ConnectionPhase::default()),
            reader: MessageReader::new(session_id),
            net_write_half,
            writer: None,
            rfs_mode: None,
            rfs_stream_mode: false,
            rfs_message_len: None,
            rfs_buffer_len: None,
            max_buf_init_size: conn_buf_init_size.saturating_mul(10),
            is_close_cursors: false,
            shutdown_mode: None,
        }
    }

    pub fn packet_context(&self) -> PacketContext {
        let (fvsn, ttc3) = self
            .client
            .compile_caps
            .and_then(|c| Some((*c.field_version, c.ttc3.0)))
            .unwrap_or_default();
        PacketContext {
            pvsn: self.client.version.unwrap_or(ProtoVersion::VERSION_10G),
            misc: self.session_id,
            bitw: self.client.bit_width,
            encd: self.client.encoding.unwrap_or(Encoding::all()),
            thick: self.client.is_thick_proto,
            fvsn,
            ttc3,
            ps: self.client.port_string,
        }
    }

    pub fn session_id(&self) -> u32 {
        self.session_id
    }

    pub fn next_seq(&mut self) -> u16 {
        if self.seq == u16::MAX {
            self.seq = 0;
        }
        self.seq += 1;
        self.seq
    }

    pub fn session_mut(&mut self) -> &mut Option<Session> {
        &mut self.session
    }

    pub fn writer_mut(&mut self) -> &mut Option<FileWriter> {
        &mut self.writer
    }

    pub fn take_writer(&mut self) -> Option<FileWriter> {
        self.writer.take()
    }

    pub fn with_writer(&mut self, writer: FileWriter) {
        self.writer = Some(writer);
    }

    pub fn server_charset(&self) -> Charset {
        self.inner.server_charset
    }

    pub fn ttc_version(&self) -> u8 {
        self.inner.ttc_version
    }

    pub fn is_large_sdu(&self) -> bool {
        self.inner.large_sdu
    }

    pub fn with_large_sdu(&mut self, large_sdu: bool) {
        self.inner.large_sdu = large_sdu;
        self.reader.large_sdu = large_sdu;
    }

    pub fn with_dgid(&mut self, dgid: u32) {
        self.inner.dgid = dgid;
    }

    // pub fn with_client_timezone(&mut self, tz: TimeZoneSpec) {
    //     self.client.tz = tz;
    // }

    pub fn dgid(&self) -> u32 {
        self.inner.dgid
    }

    // read only
    #[allow(unused)]
    pub fn server_compile_caps(&self) -> CompileCaps {
        self.inner.server_compile_caps
    }

    // read only
    #[allow(unused)]
    pub fn server_runtime_caps(&self) -> RuntimeCaps {
        self.inner.server_runtime_caps
    }

    pub fn client_tns_descriptor(&self) -> &String {
        &self.client.tns_descriptor
    }

    pub fn with_client_tns_descriptor(&mut self, tns_descriptor: &str) {
        self.client.tns_descriptor.push_str(tns_descriptor);
        trace!(self.session_id, "TNS Descriptor: {}", tns_descriptor);
    }

    pub fn with_client_cid_program(&mut self, cid_program: &str) {
        self.client.cid_program.push_str(cid_program);
    }

    pub fn with_port_string(&mut self, port_string: &str) {
        let match_count = PORT_STRING_X64.partition_point(|s| port_string.starts_with(s));
        self.client.bit_width = if match_count > 0 { 64 } else { 32 };
        self.client.port_string = if port_string.starts_with("IBMPC/WIN_NT64") {
            PortString::WIN_NT64
        } else if port_string.starts_with("IBMPC/WIN_NT") {
            PortString::WIN_NT
        } else if port_string.starts_with("Linuxi386/Linux") {
            PortString::LINUX_I386
        } else if port_string.starts_with("x86_64/Linux") {
            PortString::LINUX_X86_64
        } else if port_string.starts_with("MACOSX_x86_64/OSX") {
            PortString::MACOSX_x86_64
        } else if port_string.starts_with("IBM AIX64/") {
            PortString::AIX64
        } else if port_string.starts_with("IA64/HPUX") {
            PortString::HPUX_IA64
        } else {
            err!(self.session_id, "unknown port_string: {}", port_string);
            PortString::default()
        };
    }

    pub fn client_version(&self) -> Option<ProtoVersion> {
        self.client.version
    }

    pub fn with_client_version(&mut self, version: ProtoVersion) {
        self.with_large_sdu(version >= ProtoVersion::VERSION_12C_1);
        self.client.version = Some(version);
    }

    pub fn connection_id(&self) -> &[u8; 16] {
        &self.conn_id
    }

    // Read data from channel
    // Wake the parser
    pub async fn read(&mut self, raw: BytesMut, net_once_read_duration: Duration) -> Result<()> {
        // 添加网络用时
        if let Some(writer) = &mut self.writer {
            writer.net_read_timer.add_elapsed(net_once_read_duration);
        }

        if self.rfs_stream_mode {
            // 打印前200个字节
            if log::log_enabled!(log::Level::Trace) {
                if raw.len() > 200 {
                    trace!(self.session_id, "len:{} read: {:?}", raw.len(), raw[..200].to_vec());
                } else {
                    trace!(self.session_id, "len:{} read: {:?}", raw.len(), raw.to_vec());
                }
            }
        } else {
            if log::log_enabled!(log::Level::Trace) {
                trace!(self.session_id, "len:{} read: {:?}", raw.len(), raw.to_vec());
            }
        }

        if self.buffer.len() + raw.len() > self.max_buf_init_size {
            return Err(Error::ConnectionBufferOverflowError(self.max_buf_init_size / 1024 / 1024));
        }

        self.buffer.unsplit(raw);
        self.wake().await
    }

    // Write data to channel
    pub async fn write(&mut self, data: &[u8]) -> Result<()> {
        if let Some(writer) = &mut self.writer {
            writer.net_write_timer.reset_start();
        }
        trace!(self.session_id, "len: {}, write_data: {:?}", data.len(), data);
        match self.net_write_half.write_all(&data).await {
            Ok(_) => self
                .net_write_half
                .flush()
                .await
                .map_err(|e| Error::NetworkWriteError(e.to_string()))?,
            Err(e) => {
                return Err(Error::NetworkWriteError(e.to_string()).into());
            }
        }
        if let Some(writer) = &mut self.writer {
            writer.net_write_timer.add_elapsed_with_start();
        }
        Ok(())
    }

    // 只写 DataMessage中的 PacketData 的内容
    // format: [ 8 bytes header ] + [ 2 bytes data flags ] + data(Input)
    pub async fn write_data_message(&mut self, data: &[u8]) -> Result<()> {
        let mut buf = Vec::with_capacity(data.len() + 2);
        DataMessage::new(&data).serialize(&mut buf);
        let mut packet = Vec::with_capacity(buf.len() + 8);
        TNSPacket::new(PacketHeader::with_length(PacketType::Data, 0, self.inner.large_sdu), Some(buf)).serialize(&mut packet);
        self.write(&packet).await
    }

    pub async fn write_refuse_message(&mut self) -> Result<()> {
        let mut data = Vec::with_capacity(128);
        RefuseMessage::default().serialize(&mut data);
        self.write(&data).await
    }

    // 唤醒
    pub async fn wake(&mut self) -> Result<()> {
        loop {
            // the buffer is empty
            if self.buffer.is_empty() {
                break;
            }

            match self.reader.read(self.rfs_stream_mode, &mut self.buffer).await {
                Ok(res) => {
                    if let Some(packet) = res {
                        match &packet {
                            Message::Normal(p) => {
                                trace!(self.session_id, "Message: {:?}", p);
                            }
                            Message::Stream(s) => {
                                trace!(self.session_id, "Stream: {:?}", s.len());
                            }
                            Message::Urgent => trace!(self.session_id, "Urgent"),
                        }

                        if let Some(phase) = self.phase.take() {
                            let s = phase.to_string();
                            let next_phase = match phase.handle(self, self.session_id, packet, self.packet_context()).await {
                                Ok(p) => p,
                                Err(e @ (Error::Logoff | Error::Eof)) => return Err(e),
                                Err(e) => {
                                    err!(self.session_id, "phase::handle Error: {}", e);

                                    if self.session.is_some() {
                                        //
                                        ResetHandler::new(ConnectionPhase::Error(ErrorHandler::new(900)))
                                            .handle(self, self.session_id)
                                            .await?
                                    } else {
                                        // ORA-03106: fatal two-task communication protocol error
                                        ResetHandler::new(ConnectionPhase::Error(ErrorHandler::new(3106)))
                                            .handle(self, self.session_id)
                                            .await?
                                    }
                                }
                            };

                            debug!(self.session_id, "phase: {} -> {}", s, next_phase);
                            self.phase = Some(next_phase);
                        }
                    } else {
                        // 需要合并包的，不然不够数据
                        break;
                    }
                }
                Err(_e) => {
                    // 错误
                    RefuseHandler::default()
                        .handle(self, self.session_id, self.packet_context())
                        .await?;
                }
            }
        }
        Ok(())
    }
}
