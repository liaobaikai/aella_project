use std::collections::HashMap;

use oracle_common::{
    consts::OracleType,
    packets::{
        PacketContext,
        data::{describe::ColumnMetadata, function::ExecuteMessage},
    },
    types::Value,
};
use sqlparser::{
    ast::{Expr, ObjectNamePart, SelectItem, Statement, TableFactor},
    dialect::OracleDialect,
    parser::{Parser, ParserError},
};
use tokio::io::AsyncWrite;

use crate::{
    debug,
    error::{Error, Result},
    orad::{
        conn::Connection,
        handle::{
            ConnectionPhase,
            data::CoordinateDataHandler,
            execute::{
                funclist::{ExprType, handle_expr},
                sys::dual::CoordinateTabDualHandler,
            },
            response_error,
        },
    },
};

async fn handle_parse_error(conn: &mut Connection<impl AsyncWrite + Unpin>, sid: u32, e: ParserError) -> Result<ConnectionPhase> {
    let error_code = match e {
        ParserError::ParserError(e) => {
            if e.starts_with("Expected: )") {
                907 // missing right parenthesis
            } else if e == "Expected: identifier, found: EOF" {
                904 // invalid identifier
            } else {
                900 // invalid SQL statement 
            }
        }
        _ => 900, // invalid SQL statement
    };

    response_error(error_code, conn, sid).await
}

#[derive(Debug, Default)]
pub struct CoordinateSelectHandler;

impl CoordinateSelectHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: ExecuteMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message);

        let Some(session) = conn.session_mut() else {
            return Err(Error::Logoff);
        };

        let sql = message.sql.as_str();
        let sql = sql.trim_end_matches('\0');
        debug!(sid, "sql: {:?}", &sql);
        let ast = match Parser::parse_sql(&OracleDialect {}, &sql) {
            Ok(v) => v,
            Err(e) => {
                log::error!("{:?}", e);
                return handle_parse_error(conn, sid, e).await;
            }
        };
        debug!(sid, "AST: {:#?}", ast);
        match &ast[0] {
            Statement::Query(v) => match &*v.body {
                sqlparser::ast::SetExpr::Select(s) => {
                    let mut prehandle_cols: HashMap<String, ColumnMetadata<'_>> = HashMap::with_capacity(1024);
                    let mut prehandle_vals: HashMap<String, Value> = HashMap::with_capacity(1024);

                    let mut column_names = Vec::with_capacity(1024);

                    for select_item in &s.projection {
                        // 列别名
                        let mut id_alias = String::with_capacity(128);
                        // SELECT NAME NAME_COL_PLUS_SHOW_PARAM,DECODE(TYPE,1,'boolean',2,'string',3,'integer',4,'file',5,'number',        6,'big integer', 'unknown') TYPE,DISPLAY_VALUE VALUE_COL_PLUS_SHOW_PARAM FROM V$PARAMETER WHERE UPPER(NAME) LIKE UPPER(:NMBIND_SHOW_OBJ) ORDER BY NAME_COL_PLUS_SHOW_PARAM,ROWNUM
                        // SELECT NAME NAME_COL_PLUS_SHOW_PARAM,DECODE(TYPE,1,'boolean',2,'string',3,'integer',4,'file',5,'number',        6,'big integer', 'unknown') TYPE,DISPLAY_VALUE VALUE_COL_PLUS_SHOW_PARAM FROM V$PARAMETER WHERE UPPER(NAME) LIKE UPPER('%NAME%') ORDER BY NAME_COL_PLUS_SHOW_PARAM,ROWNUM
                        let mut expr_type = ExprType::default();
                        let mut ora_type: OracleType = OracleType::Varchar;
                        let id_name = match select_item {
                            // 预处理函数
                            SelectItem::UnnamedExpr(ex) => handle_expr(session, ex, &mut id_alias, &mut expr_type, &mut ora_type),
                            SelectItem::ExprWithAlias { expr, alias } => match expr {
                                Expr::Identifier(id) => {
                                    id_alias.push_str(&alias.value);
                                    Some(id.value.clone())
                                }
                                Expr::Function(_) => {
                                    let _ = handle_expr(session, expr, &mut id_alias, &mut expr_type, &mut ora_type);
                                    let s = id_alias.clone();
                                    id_alias.clear();
                                    id_alias.push_str(&alias.value);
                                    Some(s)
                                }
                                _ => None,
                            },
                            _ => None,
                        };
                        if id_alias.ends_with(",") {
                            id_alias.truncate(id_alias.len() - 1);
                        }

                        let id_name = if id_name.is_none() && !id_alias.is_empty() {
                            id_alias.clone()
                        } else {
                            id_name.unwrap_or_default()
                        };

                        debug!(sid, "CoordinateSelectHandler::==>{}", id_alias);
                        debug!(sid, "CoordinateSelectHandler::==>{}", id_name);

                        // 函数
                        if expr_type == ExprType::Const || expr_type == ExprType::Function {
                            // 只保留一次，多次使用
                            if !column_names.contains(&id_alias) {
                                prehandle_cols.insert(
                                    id_alias.clone(),
                                    ColumnMetadata::new_varchar(ctx, false, String::new(), id_alias.clone(), column_names.len() as u16),
                                );
                                prehandle_vals.insert(id_alias.clone(), Value::String(id_name));
                            }
                            column_names.push(id_alias);
                        } else {
                            if !id_name.is_empty() {
                                // 不支持计算
                                column_names.push(id_name);
                            } else {
                                column_names.push("<NULL>".to_string());
                            }
                        }
                    }
                    let mut owner = String::new();
                    let mut table_name = String::new();
                    for from_value in &s.from {
                        match &from_value.relation {
                            TableFactor::Table {
                                name,
                                alias: _,
                                args: _,
                                with_hints: _,
                                version: _,
                                with_ordinality: _,
                                partitions: _,
                                json_path: _,
                                sample: _,
                                index_directives: _,
                                inheritance: _,
                            } => {
                                for id in &name.0 {
                                    match id {
                                        ObjectNamePart::Identifier(id_val) => {
                                            if table_name.is_empty() {
                                                table_name = id_val.value.to_uppercase();
                                            } else {
                                                owner = table_name;
                                                table_name = id_val.value.to_uppercase();
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    if owner.is_empty() {
                        owner = conn.session.as_ref().and_then(|s| Some(s.user.to_uppercase())).unwrap_or_default();
                    }
                    debug!(sid, "CoordinateSelectHandler::column_names==>{:?}", column_names);
                    debug!(sid, "CoordinateSelectHandler::owner==>{}", owner);
                    debug!(sid, "CoordinateSelectHandler::table_name==>{}", table_name);

                    return CoordinateSelectTabHandler::default()
                        .handle(conn, sid, prehandle_cols, prehandle_vals, column_names, owner, table_name, ctx)
                        .await;

                    // 942: table or view does not exist
                    // let di: DescribeInfoMessage<'_> = DescribeInfoMessage::new(ctx, columns, values)?;
                    // let mut buf = Vec::with_capacity(512);
                    // di.serialize(&mut buf);
                    // conn.write_data_message(&buf).await?;
                }
                _ => {}
            },
            _ => {}
        }

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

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
            "V$PARAMETER" => {
                
            }
            _ => {}
        }

        // table or view does not exist
        response_error(942, conn, sid).await
    }
}
