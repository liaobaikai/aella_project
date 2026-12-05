use std::collections::HashMap;

use oracle_common::{
    io::MySerialize,
    packets::{
        PacketContext,
        data::describe::{ColumnMetadata, DescribeInfoMessage},
    },
    types::Value,
};
use tokio::io::AsyncWrite;

use crate::{
    debug,
    error::Result,
    orad::{
        conn::Connection,
        handle::{ConnectionPhase, data::CoordinateDataHandler},
    },
};

// 分发查询表
#[derive(Debug, Default)]
pub struct CoordinateTabSystemHelpHandler;

impl CoordinateTabSystemHelpHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        prehanle_cols: HashMap<String, ColumnMetadata<'_>>, // 含函数的列
        prehanle_vals: HashMap<String, Value>,              // 含函数的列值
        column_names: Vec<String>,                          // 最终需要返回给客户端的列名
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        let mut columns = Vec::with_capacity(column_names.len());
        let mut values = Vec::with_capacity(column_names.len());

        for column_name in &column_names {
            if let Some(col) = prehanle_cols.get(column_name).cloned() {
                columns.push(col);
                if let Some(val) = prehanle_vals.get(column_name).cloned() {
                    values.push(val);
                }
                continue;
            }

            // 处理其他列，常见计算
            // 不处理，直接留空
            columns.push(ColumnMetadata::new_varchar(
                ctx,
                false,
                String::new(),
                column_name.clone(),
                columns.len() as u16,
            ));
            values.push(Value::String(column_name.clone()));
        }

        let di: DescribeInfoMessage<'_> = DescribeInfoMessage::new(ctx, columns, values)?;
        debug!(sid, "di: {:?}", di);
        let mut buf = Vec::with_capacity(512);
        di.serialize(&mut buf);
        conn.write_data_message(&buf).await?;

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}
