use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
    process::exit,
};

use rand::prelude::*;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};

use crate::{
    auth::{
        CACHING_SHA2_PASSWORD_PLUGIN_NAME, ED25519_PLUGIN_NAME, MYSQL_CLEAR_PASSWORD_PLUGIN_NAME,
        MYSQL_NATIVE_PASSWORD_PLUGIN_NAME, MYSQL_OLD_PASSWORD_PLUGIN_NAME,
        caching_sha2_password_serialize,
    }, global_locks::USER_CACHING_SHA2_PASSWORD, variable::sysvars
};

// show databases返回，默认只有一个mysql数据库
#[allow(unused)]
pub struct Database {
    name: Vec<String>,
}

#[allow(unused)]
impl Database {
    pub fn new() -> Self {
        let name = vec!["mysql".to_owned()];
        Self { name }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct User {
    table_schema: String,
    table_name: String,
    host: String,
    user: String,
    // 兼容密码算法
    password: String,
    //
    authentication_string: String,
    // caching_sha2_password
    plugin: String,
    account_locked: bool,
    password_last_changed: usize,
}

fn sha1_1(bytes: impl AsRef<[u8]>) -> [u8; 20] {
    Sha1::digest(bytes).into()
}

pub fn generate_random_string(length: usize) -> String {
    const CHARSET: &[u8] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789,./:|~#%^-+";
    let mut rng = rand::rng();

    (0..length)
        .map(|_| {
            let idx = rng.random_range(0..CHARSET.len());
            CHARSET[idx] as char
        })
        .collect()
}

impl User {
    const FILE_NAME: &'static str = "user.json";
    const SCHEMA: &'static str = "mysql";

    pub fn new(user: String, password: String, plugin: String) -> Self {
        let (native_password, authentication_string) = match plugin.to_lowercase().as_str() {
            MYSQL_NATIVE_PASSWORD_PLUGIN_NAME => (
                String::new(),
                format!("*{}", hex::encode(sha1_1(sha1_1(&password))).to_uppercase()),
            ),
            CACHING_SHA2_PASSWORD_PLUGIN_NAME => (
                format!("*{}", hex::encode(sha1_1(sha1_1(&password))).to_uppercase()),
                caching_sha2_password_serialize(&password),
            ),
            MYSQL_CLEAR_PASSWORD_PLUGIN_NAME => (String::new(), password),
            ED25519_PLUGIN_NAME | MYSQL_OLD_PASSWORD_PLUGIN_NAME => {
                log::error!("Auth plugin {} is not supported", plugin);
                exit(127)
            }
            _ => (String::new(), String::new()),
        };

        Self {
            table_schema: "mysql".to_owned(),
            table_name: "user".to_owned(),
            host: "%".to_owned(),
            user: user.to_lowercase(),
            password: native_password,
            authentication_string,
            plugin,
            account_locked: false,
            password_last_changed: 0,
        }
    }

    // pub fn user(&self) -> &String {
    //     &self.user
    // }

    pub fn plugin(&self) -> &String {
        &self.plugin
    }

    pub fn authentication_string(&self) -> &String {
        &self.authentication_string
    }

    pub fn password(&self) -> &String {
        &self.password
    }
}

// 加载所有用户
#[allow(deprecated)]
pub fn get_user(name: String) -> Option<User> {
    let user_file = Path::new(sysvars().datadir())
        .join(User::SCHEMA)
        .join(User::FILE_NAME);
    if !user_file.exists() {
        // 首次初始化
        let password = generate_random_string(12);
        log::info!("A temporary password is generated for root@%: {}", password);
        let user = User::new(
            "root".to_owned(),
            password.clone(),
            sysvars().default_authentication_plugin().clone(),
        );
        {
            USER_CACHING_SHA2_PASSWORD.write().insert("root".to_owned(), password);
        }
        if name.to_lowercase() == "root".to_owned() {
            return Some(user);
        }
    } else {
        let data = match File::open(&user_file) {
            Ok(mut f) => {
                let mut buf = String::new();
                f.read_to_string(&mut buf).unwrap();
                buf
            }
            Err(e) => {
                log::error!("File {:?} open failed, {:?}", user_file.display(), e);
                return None;
            }
        };
        let users: Vec<User> = match serde_json::from_str(&data) {
            Ok(list) => list,
            Err(e) => {
                log::error!("File {:?} parse failed, {:?}", user_file.display(), e);
                return None;
            }
        };

        for user in users {
            if user.user == name.to_lowercase() {
                return Some(user);
            }
        }
    }

    None
}

// 保存文件
pub fn save_users(users: Vec<User>) {
    let user_file = Path::new(sysvars().datadir())
        .join(User::SCHEMA)
        .join(User::FILE_NAME);

    if !user_file.exists() {
        if let Err(e) = std::fs::create_dir_all(Path::new(sysvars().datadir()).join(User::SCHEMA)) {
            log::error!("mysql schema directory  {} create failed, {:?}", Path::new(sysvars().datadir()).join(User::SCHEMA).display(), e);
            return;
        }
    }

    let buf = match serde_json::to_string(&users) {
        Ok(data) => data,
        Err(e) => {
            log::error!("mysql.user data encode failed, {:?}", e);
            return;
        }
    };

    let mut file = match OpenOptions::new()
        .truncate(true)
        .create(true)
        .write(true)
        .open(&user_file)
    {
        Ok(file) => file,
        Err(e) => {
            log::error!("File {:?} open failed, {:?}", user_file.display(), e);
            return;
        }
    };

    if let Err(e) = file.write_all(&mut buf.as_bytes()) {
        log::error!("File {:?} write failed, {:?}", user_file.display(), e);
        return;
    }

    if let Err(e) = file.flush() {
        log::error!("File {:?} flush failed, {:?}", user_file.display(), e);
        return;
    }
}


