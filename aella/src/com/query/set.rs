use std::collections::HashMap;

use sqlparser::ast::Expr;

use crate::{com::query::get_var, variable::{get_session_var, Variable}};

pub fn get_var_setting_key(variable: sqlparser::ast::ObjectName) -> (String, bool, bool, bool) {
    let mut name = String::new();
    let mut global = false;
    let mut session = false;
    let mut user = false;
    for part in variable.0 {
        log::debug!("get_var_setting_key::part: {:?}", part);
        match part {
            sqlparser::ast::ObjectNamePart::Identifier(id) => {
                if id.value.to_lowercase().starts_with("@@global") {
                    global = true;
                    continue;
                } else if id.value.to_lowercase().starts_with("@@session"){
                    session = true;
                    continue;
                } else if id.value.starts_with("@@") {
                    session = true;
                    name.push_str(&id.value.trim_start_matches("@@"));
                    continue;
                } else if id.value.starts_with("@") {
                    user = true;
                    name.push_str(&id.value);
                    continue;
                }
                name.push_str(&id.value);
            }
            _ => {}
        }
    }
    (name, global, session, user)
}

// 如果是@的话,则在内存取
pub fn get_var_setting_value(
    session_vars: &mut Variable,
    user_vars: &mut HashMap<String, String>,
    exp: Expr,
) -> Result<String, anyhow::Error> {
    let value = match exp {
        Expr::Identifier(id) => {
            if id.value.starts_with("@@") {
                // 系统变量
                get_session_var(session_vars, &id.value)?
            } else if id.value.starts_with("@") {
                // 用户定义变量
                match user_vars.get(&id.value) {
                    Some(value) => value.clone(),
                    None => String::new()
                }
            } else {
                String::new()
            }
        }
        Expr::CompoundIdentifier(cid) => {
            let (value, _name) = get_var(session_vars, user_vars, cid)?;
            value
        }
        Expr::Value(vw) => match vw.value {
            sqlparser::ast::Value::SingleQuotedString(s)
            | sqlparser::ast::Value::DoubleQuotedString(s) => s,
            sqlparser::ast::Value::Number(val, _) => val,
            _ => String::new(),
        },
        _ => String::new(),
    };
    Ok(value)
}
