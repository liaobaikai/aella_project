use std::collections::HashMap;

use oracle_common::{
    packets::{PacketContext, data::describe::ColumnMetadata},
    types::Value,
};
use tokio::io::AsyncWrite;

use crate::{
    error::Result, orad::{
        conn::Connection, handle::{ConnectionPhase, execute::sys::dual::CoordinateTabDualHandler, response_error},
    },
};

pub mod dual;
pub mod instance;
pub mod user;

// 分发查询表
#[derive(Debug, Default)]
pub struct CoordinateSelectTabHandler;

impl CoordinateSelectTabHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        prehanle_cols: HashMap<String, ColumnMetadata<'_>>, // 含函数的列
        prehanle_vals: HashMap<String, Value>,              // 含函数的列值
        column_names: Vec<String>,                          // 最终需要返回给客户端的列名
        _owner: String,
        table_name: String,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        match table_name.as_str() {
            "DUAL" => {
                return CoordinateTabDualHandler::default()
                    .handle(conn, sid, prehanle_cols, prehanle_vals, column_names, ctx)
                    .await;
            }
            _ => {}
        }

        // table or view does not exist
        response_error(942, conn, sid).await
    }
}
