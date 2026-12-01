use chrono::Local;
use oracle_common::consts::OracleType;
use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Value};

use crate::orad::sess::Session;

pub fn xs_sys_context(sess: &mut Session, namespace: String, parameter: String) -> Option<String> {
    match namespace.to_uppercase().as_str() {
        "XS$SESSION" => match parameter.to_uppercase().as_str() {
            "USERNAME" => Some(sess.user.clone()),
            _ => None,
        },
        _ => None,
    }
}

pub fn sys_context(sess: &mut Session, namespace: String, parameter: String) -> Option<String> {
    match namespace.to_uppercase().as_str() {
        "USERENV" => match parameter.to_uppercase().as_str() {
            "CDB_NAME" => sess.user_env.cdb_name.clone(),
            "CON_NAME" => sess.user_env.con_name.clone(),
            "IS_APPLICATION_ROOT" => sess.user_env.is_application_root.clone(),
            "SESSION_USER" => sess.user_env.session_user.clone(),
            "SESSION_USERID" => sess.user_env.session_userid.clone(),
            "CURRENT_USER" => sess.user_env.current_user.clone(),
            "CURRENT_USERID" => sess.user_env.current_userid.clone(),
            "ISDBA" => sess.user_env.isdba.clone(),
            "PROXY_USER" => sess.user_env.proxy_user.clone(),
            "PROXY_USERID" => sess.user_env.proxy_userid.clone(),
            "AUTHENTICATION_TYPE" => sess.user_env.authentication_type.clone(),
            "AUTHENTICATION_METHOD" => sess.user_env.authentication_method.clone(),
            "AUTHENTICATED_IDENTITY" => sess.user_env.authenticated_identity.clone(),
            "IDENTIFICATION_TYPE" => sess.user_env.identification_type.clone(),
            "HOST" => sess.user_env.host.clone(),
            "OS_USER" => sess.user_env.os_user.clone(),
            "IP_ADDRESS" => sess.user_env.ip_address.clone(),
            "NETWORK_PROTOCOL" => sess.user_env.network_protocol.clone(),
            "TERMINAL" => sess.user_env.terminal.clone(),
            "CLIENT_INFO" => sess.user_env.client_info.clone(),
            "CLIENT_IDENTIFIER" => sess.user_env.client_identifier.clone(),
            "DB_NAME" => sess.user_env.db_name.clone(),
            "DB_DOMAIN" => sess.user_env.db_domain.clone(),
            "DB_UNIQUE_NAME" => sess.user_env.db_unique_name.clone(),
            "INSTANCE" => sess.user_env.instance.clone(),
            "INSTANCE_NAME" => sess.user_env.instance_name.clone(),
            "SESSIONID" => sess.user_env.sessionid.clone(),
            "CURRENT_SCHEMA" => sess.user_env.current_schema.clone(),
            "CURRENT_SCHEMAID" => sess.user_env.current_schemaid.clone(),
            "LANGUAGE" => sess.user_env.language.clone(),
            "LANG" => sess.user_env.lang.clone(),
            "NLS_TERRITORY" => sess.user_env.nls_territory.clone(),
            "NLS_CURRENCY" => sess.user_env.nls_currency.clone(),
            "NLS_DATE_FORMAT" => sess.user_env.nls_date_format.clone(),
            "NLS_DATE_LANGUAGE" => sess.user_env.nls_date_language.clone(),
            "NLS_SORT" => sess.user_env.nls_sort.clone(),
            "ENTRYID" => sess.user_env.entryid.clone(),
            "MODULE" => sess.user_env.module.clone(),
            "ACTION" => sess.user_env.action.clone(),
            "BG_JOB_ID" => sess.user_env.bg_job_id.clone(),
            "FG_JOB_ID" => sess.user_env.fg_job_id.clone(),
            "AUTHENTICATION_DATA" => sess.user_env.authentication_data.clone(),
            _ => None,
        },
        _ => None,
    }
}

pub fn handle_expr(sess: &mut Session, ex: &Expr, alias: &mut String, is_function: &mut bool, ora_type: &mut OracleType) -> Option<String> {
    let mut result = None;
    match ex {
        Expr::Function(func) => {
            let func_name = func.name.to_string().to_uppercase();
            alias.push_str(&func_name);
            alias.push_str("(");
            *is_function = true;

            let mut values = match &func.args {
                FunctionArguments::List(arg_list) => {
                    let mut values = Vec::with_capacity(arg_list.args.len());
                    for arg in &arg_list.args {
                        let arg_value = match arg {
                            FunctionArg::Unnamed(v) => match v {
                                FunctionArgExpr::Expr(ex2) => handle_expr(sess, &ex2, alias, is_function, ora_type).unwrap_or_default(),
                                FunctionArgExpr::Wildcard => {
                                    alias.push_str("*");
                                    String::from("*")
                                }
                                _ => String::new(),
                            },
                            _ => String::new(),
                        };
                        log::debug!("arg_value: {:?}", arg_value);
                        values.push(arg_value);
                    }
                    values
                }
                _ => Vec::new(),
            };
            match func_name.as_str() {
                "DECODE" => {
                    if values.len() <= 2 {
                        log::error!("not enough arguments for function");
                        return None;
                    }
                    let first_value = values.remove(0);
                    let has_default = values.len() % 2 != 0;
                    let pair_count = if has_default { values.len() - 1 } else { values.len() };
                    for value in values[..pair_count].chunks(2) {
                        if first_value == *value[0] {
                            return Some(value[1].clone());
                        }
                    }
                    if has_default {
                        result = values.last().cloned()
                    }
                }
                "XS_SYS_CONTEXT" => {
                    let mut it = values.iter();
                    result = xs_sys_context(sess, it.next().cloned().unwrap_or_default(), it.next().cloned().unwrap_or_default());
                }
                "SYS_CONTEXT" => {
                    let mut it = values.iter();
                    result = sys_context(sess, it.next().cloned().unwrap_or_default(), it.next().cloned().unwrap_or_default());
                }
                "COUNT" => {
                    result = Some(format!("COUNT({})", values.join(",")));
                }
                "NOW" => {}
                _ => {}
            }
            if alias.ends_with(",") {
                alias.truncate(alias.len() - 1);
            }
            alias.push_str(")");
            alias.push_str(",");
        }
        Expr::Identifier(id) => {
            let _id = id.value.to_uppercase();
            let id_ref = _id.as_str();
            alias.push_str(id_ref);
            alias.push_str(",");
            result = match id_ref {
                "ORA_DATABASE_NAME" => {
                    *is_function = true;
                    *ora_type = OracleType::Varchar;
                    sess.user_env.db_name.clone()
                }
                "USER" | "ORA_LOGIN_USER" => {
                    *is_function = true;
                    *ora_type = OracleType::Varchar;
                    Some(sess.user.clone())
                }
                "SYSDATE" | "NOW" => {
                    *is_function = true;
                    *ora_type = OracleType::Date;
                    Some(Local::now().format("%Y-%m-%d %H:%M:%S").to_string())
                }
                "SYSTIMESTAMP" | "TIMESTAMP" => {
                    *is_function = true;
                    *ora_type = OracleType::Timestamp;
                    Some(Local::now().format("%Y-%m-%d %H:%M:%S%.6f %:z").to_string())
                }
                "UID" => {
                    *ora_type = OracleType::Number;
                    Some("0".to_string())
                },
                "ROWID" => {
                    *ora_type = OracleType::Varchar;
                    Some("".to_string())
                },
                _ => None,
            };
        }
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => {
                *ora_type = OracleType::Varchar;
                alias.push_str("'");
                alias.push_str(s);
                alias.push_str("',");
                result = Some(s.clone());
            }
            Value::DoubleQuotedString(s) => {
                *ora_type = OracleType::Varchar;
                alias.push_str("\"");
                alias.push_str(s);
                alias.push_str("\",");
                result = Some(s.clone());
            }
            Value::Number(s, _flag) => {
                *ora_type = OracleType::Number;
                alias.push_str(s);
                alias.push_str(",");
                result = Some(s.clone());
            }
            _ => {
                result = Some(v.value.to_string());
            }
        },
        _ => {}
    }
    result
}

#[cfg(test)]
#[allow(unused)]
mod tests {
    use oracle_common::flags::AuthMode;
    use sqlparser::{
        ast::{
            Expr::{self},
            FunctionArg, FunctionArgExpr, FunctionArguments, Query, SelectItem, Statement, Value,
        },
        dialect::OracleDialect,
        parser::Parser,
    };

    use crate::orad::handle::execute::funclist::*;

    #[test]
    fn test() {
        let mut sess = Session::new(
            1,
            "LBK".to_string(),
            AuthMode::all(),
            oracle_common::consts::ProtoVersion::VERSION_10G,
        );
        println!("{:?}", xs_sys_context(&mut sess, "XS$SESSION".to_string(), "USERNAME".to_string()));

        let dialect = OracleDialect {};

        // let sql = "SELECT DECODE(USER, 'XS$NULL',  XS_SYS_CONTEXT('XS$SESSION','USERNAME'), USER) FROM SYS.DUAL";
        // let ast = Parser::parse_sql(&dialect, sql).unwrap();
        // println!("AST: {:#?}", ast);

        // match &ast[0] {
        //     Statement::Query(v) => match &*v.body {
        //         sqlparser::ast::SetExpr::Select(s) => {
        //             for select_item in &s.projection {
        //                 let mut alias = String::with_capacity(128);
        //                 let value = match select_item {
        //                     SelectItem::UnnamedExpr(ex) => handle_function_expr(&mut sess, ex, &mut alias),
        //                     _ => String::new(),
        //                 };
        //                 if alias.ends_with(",") {
        //                     alias.truncate(alias.len() - 1);
        //                 }
        //                 println!("==>{}", alias);
        //                 println!("==>{}", value);
        //             }
        //         }
        //         _ => {}
        //     },
        //     _ => {}
        // }

        let sql = "SELECT SYS_CONTEXT('USERENV','CDB_NAME'),    SYS_CONTEXT('USERENV','CON_NAME'),    SYS_CONTEXT('USERENV','IS_APPLICATION_ROOT')    FROM SYS.DUAL";
        let ast = Parser::parse_sql(&dialect, sql).unwrap();
        println!("AST: {:#?}", ast);

        match &ast[0] {
            Statement::Query(v) => match &*v.body {
                sqlparser::ast::SetExpr::Select(s) => {
                    for select_item in &s.projection {
                        let mut alias = String::with_capacity(128);
                        let mut ora_type = OracleType::Varchar;
                        let value = match select_item {
                            SelectItem::UnnamedExpr(ex) => handle_expr(&mut sess, ex, &mut alias, &mut true, &mut ora_type).unwrap_or_default(),
                            _ => String::new(),
                        };
                        if alias.ends_with(",") {
                            alias.truncate(alias.len() - 1);
                        }
                        println!("==>{}", alias);
                        println!("==>{}", value);
                    }
                }
                _ => {}
            },
            _ => {}
        }
    }
}
