use oracle_common::{
    consts::{DatabaseShutdownMode, SQLType},
    io::MySerialize,
    packets::{
        PacketContext,
        data::{
            error::ErrorMessage,
            function::{FunctionMessage, PacketData, VersionMessage, fetch::FetchMessage},
            param::ParameterMessage,
            status::StatusMessage,
        },
    },
    raw::{RawBytes, RawInt},
};
use tokio::io::AsyncWrite;

use crate::{
    debug, error::Result, orad::{
        BANNER, conn::Connection, global_locks::AELLA_STATUS, handle::{
            ConnectionPhase, FunctionHandler, auth::{AuthenticationHandler, GetSesskeyHandler}, data::CoordinateDataHandler, execute::CoordinateExecuteHandler, response_error, rfs::CoordinateRFSHandler,
        }, param::sysvars,
    },
};

#[derive(Debug, Default)]
pub struct CoordinateFunctionHandler;

impl FunctionHandler for CoordinateFunctionHandler {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: FunctionMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", *packet.function_code);

        match packet.read_data(ctx)? {
            PacketData::AuthPhaseOne(message) => GetSesskeyHandler::default().handle(conn, sid, message, ctx).await,
            PacketData::AuthPhaseTwo(message) => AuthenticationHandler::default().handle(conn, sid, message, ctx).await,
            PacketData::DescribeAny(message) => {
                debug!(sid, "message: {:?}", message);
                // ResetHandler::new(ConnectionPhase::Error(ErrorHandler::new(900)))
                //     .handle(conn, sid)
                //     .await
                response_error(900, conn, sid).await
            }
            PacketData::Logoff => LogoffHandler::default().handle(conn, sid).await,
            PacketData::OStop(s) => StopHandler::default().handle(conn, sid, s, ctx).await,
            PacketData::Commit => CommitHandler::default().handle(conn, sid).await,
            PacketData::Fetch(message) => FetchHandler::default().handle(conn, sid, message, ctx).await,
            PacketData::OArchive => ArchiveHandler::default().handle(conn, sid, ctx).await,
            PacketData::OVersion(message) => VersionHandler::default().handle(conn, sid, message, ctx).await,
            PacketData::RFS(message) => CoordinateRFSHandler::default().handle(conn, sid, message, ctx).await,
            PacketData::Execute(message) => CoordinateExecuteHandler::default().handle(conn, sid, message, ctx).await,
            _ => Ok(ConnectionPhase::Data(CoordinateDataHandler::default())),
        }
    }
}

#[derive(Debug, Default)]
pub struct StopHandler;

impl StopHandler {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        mode: DatabaseShutdownMode,
        _ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", mode);

        // 如果不是 sysdba/sysoprt ，则没有权限
        if let Some(ref sess) = conn.session
            && (sess.is_sysdba() || sess.is_sysoper())
        {
            // 有shutdown权限
            let data = [
                8, 1, 0, 0, 0, //
                9, // 状态
                1, 0, 0, 0, //状态值
                0, 0, // SEQ
            ];
            conn.write_data_message(&data).await?;
            conn.shutdown_mode = Some(mode);
            return Ok(ConnectionPhase::Data(CoordinateDataHandler::default()));
        }

        // ORA-01031: insufficient privileges
        response_error(1031, conn, sid).await
    }
}

#[derive(Debug, Default)]
pub struct VersionHandler;

impl VersionHandler {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: VersionMessage,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", packet);
        // let (git_commit_short_version, _) = env!("GIT_COMMIT").split_at(8);
        // let banner = &format!("{} (OC Version {}, Commit: {})", BANNER, oracle_common::version(), git_commit_short_version);
        let over = ParameterMessage::with_version(BANNER, ctx);
        debug!(sid, "rsp: {:?}", over);

        let mut data = Vec::with_capacity(512);
        over.serialize(&mut data);
        conn.write_data_message(&data).await?;

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

// OArchive
#[derive(Debug, Default)]
pub struct ArchiveHandler;

impl ArchiveHandler {
    async fn handle(self, conn: &mut Connection<impl AsyncWrite + Unpin>, sid: u32, ctx: PacketContext) -> Result<ConnectionPhase> {
        let mut data = Vec::with_capacity(256);
        let dest = sysvars().standby_archive_dest(0);

        // 等待被归档的下一个日志文件的序列号
        let mut next_log_sequence_to_archive = 0;
        // 数据库当前正在写入的在线重做日志的序列号
        let mut current_log_sequence = 0;
        // 当前在线重做日志组中最小的序列号
        let oldest_online_log_sequence = 0;
        // 自动归档
        let mut automatic_archival = 0;
        // 处于归档模式
        let mut database_log_mode = 0;

        if let Some(instance_status) = { AELLA_STATUS.read().get(&conn.dgid()).cloned() } {
            for its in instance_status.its {
                if *its.thrd == 1 {
                    current_log_sequence = *its.csq;
                    next_log_sequence_to_archive = *its.seq;
                }
            }
            automatic_archival = 1;
            database_log_mode = 1;
        }

        let message = ParameterMessage::OArchive {
            archive_destination: RawBytes::new(dest.as_bytes()),                     // 归档目录
            next_log_sequence_to_archive: RawInt::new(next_log_sequence_to_archive), // 下一个需要归档的日志
            current_log_sequence: RawInt::new(current_log_sequence),                 // 当前的日志序号
            oldest_online_log_sequence: RawInt::new(oldest_online_log_sequence),     //
            automatic_archival: RawInt::new(automatic_archival),
            database_log_mode: RawInt::new(database_log_mode),
            status: StatusMessage::new(5, conn.next_seq()),
            ctx,
        };
        debug!(sid, "rsp: {:?}", message);
        message.serialize(&mut data);
        conn.write_data_message(&data).await?;

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

#[derive(Debug, Default)]
pub struct CommitHandler;

impl CommitHandler {
    async fn handle(self, conn: &mut Connection<impl AsyncWrite + Unpin>, sid: u32) -> Result<ConnectionPhase> {
        debug!(sid, "msg: Commit");
        // Auto-commit?
        let status_message = StatusMessage::new(5, conn.next_seq());
        let mut buf = Vec::with_capacity(8);
        status_message.serialize(&mut buf);
        conn.write_data_message(&buf).await?;

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

#[derive(Debug, Default)]
pub struct LogoffHandler;

impl LogoffHandler {
    async fn handle(self, conn: &mut Connection<impl AsyncWrite + Unpin>, sid: u32) -> Result<ConnectionPhase> {
        debug!(sid, "msg: Logoff");

        let status_message = StatusMessage::new(1, conn.next_seq());
        let mut buf = Vec::with_capacity(8);
        status_message.serialize(&mut buf);
        conn.write_data_message(&buf).await?;

        if let Some(session) = conn.session_mut() {
            session.logoff = true;
        }

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

#[derive(Debug, Default)]
pub struct FetchHandler;

impl FetchHandler {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        packet: FetchMessage,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", packet);

        let mut buf = Vec::with_capacity(256);
        let oer = ErrorMessage::new(
            ctx,
            1403,
            b"ALA-01403: no data found\n",
            conn.next_seq(),
            conn.next_seq() as u8 + 1,
            SQLType::Select,
        );
        debug!(sid, "msg: {:?}", oer);
        oer.serialize(&mut buf);
        conn.write_data_message(&buf).await?;

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}
