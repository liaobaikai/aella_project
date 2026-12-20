use std::path::Path;

use oracle_common::{packets::{
    PacketContext,
    data::{
        function::rfs::RFSMessage,
        rfx::{ParameterRFXMessage, RfxMode},
    },
}};
use tokio::{fs, io::AsyncWrite};

use crate::{
    debug,
    error::{Error, Result},
    info_with_ss,
    orad::{
        conn::Connection,
        handle::{ConnectionPhase, RFSHandler, data::CoordinateDataHandler, rfs::update_instance_status},
        io::writer::FileWriter,
        param::{sys_inst_vars, sysvars},
    },
};

/// The following variables can be used in the format:
/// - %n database name
/// - %s log sequence number
/// - %S log sequence number, zero filled
/// - %t thread number
/// - %T thread number, zero filled
/// - %a activation ID
/// - %d database ID
/// - %r resetlogs ID that ensures unique names are constructed for the archived log files across multiple incarnations of the database
pub fn log_archive_format(rfs: &RFSMessage<'_>) -> String {
    let mut s_format = sysvars().log_archive_format();
    let name = match &rfs.rfsgdbn {
        Some(v) => v.as_str().to_string(),
        None => String::new(),
    };
    s_format = s_format.replace("%n", &name);
    s_format = s_format.replace("%s", &*rfs.rfsseq.to_string());
    s_format = s_format.replace("%t", &*rfs.rfsthrd.to_string());
    s_format = s_format.replace("%a", &*rfs.rfsacid.to_string());
    s_format = s_format.replace("%d", &*rfs.rfsdbi.to_string());
    let resetlogs_id = match &rfs.rfsarb {
        Some(v) => *v.icrlc,
        None => 0,
    };
    s_format = s_format.replace("%r", &resetlogs_id.to_string());

    s_format = s_format.replace("%S", &format!("{:05}", *rfs.rfsseq));
    s_format = s_format.replace("%T", &format!("{:05}", *rfs.rfsseq));

    s_format
}

#[derive(Debug, Default)]
pub struct RFSCreateHandler;

impl RFSHandler for RFSCreateHandler {
    fn build_response_message<'a>(
        &self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        message: &RFSMessage<'a>,
        ctx: PacketContext,
        mode: RfxMode<'a>,
    ) -> ParameterRFXMessage<'a> {
        ParameterRFXMessage::new(
            mode,
            ctx,
            conn.dgid(),
            0,
            0x21030,
            message.rfsarb,
            message.rfsic,
            conn.next_seq(),
            message.rfsseq != message.rfscsq,
        )
    }

    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: RFSMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message);

        info_with_ss!(
            sid,
            *message.rfsthrd,
            *message.rfsseq,
            "BLKS:{} {}",
            *message.rfsalsiz,
            if message.rfsseq == message.rfscsq {
                "(Current)".to_owned()
            } else {
                format!("(Archived) CURRENT_SEQ:{}", *message.rfscsq)
            },
        );

        update_instance_status(&message, conn, false, false, false, None, "RFSCREATE").await?;

        let standby_archive_dest = sysvars().standby_archive_dest(*message.rfsdbi);
        let path = Path::new(&standby_archive_dest);
        if !path.exists() {
            fs::create_dir_all(&path)
                .await
                .map_err(|e| Error::DirCreateError(path.display().to_string(), e.into()))?;
        }

        let file_path = path.join(log_archive_format(&message));
        self.response(
            conn,
            sid,
            &message,
            ctx,
            RfxMode::Create {
                name: Some(file_path.as_os_str().to_str().unwrap_or_default()),
            },
        )
        .await?;
        conn.rfs_mode = Some(*message.rfsmod);

        let enable_checksum = sysvars().enable_checksum();
        let fixed_redo_header_on_switch = sysvars().fixed_redo_header_on_switch();
        let readonly_on_close = sysvars().readonly_on_close();
        let datetime_format = sys_inst_vars(&conn.client.service_name)
            .and_then(|iv| iv.datetime_format())
            .unwrap_or(String::from("%m/%d/%y %H:%M:%S"));

        // LGWR
        let writer = FileWriter::new(
            file_path,
            conn,
            &message,
            readonly_on_close,
            enable_checksum,
            fixed_redo_header_on_switch,
            datetime_format,
        )
        .await?;
        conn.with_writer(writer);

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}
