
use oracle_common::{
    flags::ExecOptions,
    packets::{
        PacketContext,
        data::{function::ExecuteMessage},
    },
};
use sqlparser::{dialect::OracleDialect, parser::Parser};
use tokio::io::AsyncWrite;

pub mod alter;
pub mod create;
pub mod funclist;
pub mod select;
pub mod sys;
pub mod system;

use crate::{
    debug, err,
    error::Result,
    orad::{
        conn::Connection,
        handle::{
            ConnectionPhase,
            execute::{
                alter::{AlterDatabaseHandler, AlterUserHandler},
                create::CreateUserHandler,
                select::CoordinateSelectHandler,
            },
            response_error,
        },
    },
};

pub fn to_uppercase(s: Option<&str>) -> Option<String> {
    s.map(|s| s.to_uppercase())
}

#[derive(Debug, Default)]
pub struct CoordinateExecuteHandler;

impl CoordinateExecuteHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: ExecuteMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message);

        // match message.sql.as_str() {
        //     "SELECT DECODE(USER, 'XS$NULL',  XS_SYS_CONTEXT('XS$SESSION','USERNAME'), USER) FROM SYS.DUAL\0"
        //     "SELECT SYS_CONTEXT('USERENV','CDB_NAME'),    SYS_CONTEXT('USERENV','CON_NAME'),    SYS_CONTEXT('USERENV','IS_APPLICATION_ROOT')    FROM SYS.DUAL\0" => {

        //     }
        // }
        if message.exec_options.get().contains(ExecOptions::FETCH) {
            // FETCH
            return CoordinateSelectHandler::default().handle(conn, sid, message, ctx).await;
        }

        // Extend: ALTER DATABASE
        if message.exec_options.get().contains(ExecOptions::EXECUTE) {
            let sql = message.sql.as_str().replace("\n", " ");
            let mut it = sql.split_ascii_whitespace();
            match (to_uppercase(it.next()).as_deref(), to_uppercase(it.next()).as_deref()) {
                (Some("CREATE"), Some("USER")) => return CreateUserHandler::default().handle(conn, sid, message, it, ctx).await,
                (Some("ALTER"), Some("USER")) => return AlterUserHandler::default().handle(conn, sid, message, it, ctx).await,
                (Some("ALTER"), Some("DATABASE")) => return AlterDatabaseHandler::default().handle(conn, sid, message, it, ctx).await,
                _ => match Parser::parse_sql(&OracleDialect {}, &sql) {
                    Ok(ast) => {
                        debug!(sid, "ast: {:#?}", ast);
                    }
                    Err(e) => {
                        err!(sid, "{e}");
                    }
                },
            }
        }

        response_error(900, conn, sid).await
    }
}
