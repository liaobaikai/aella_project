use bytes::BytesMut;
use mysql_common::packets::AuthPlugin;
use sha1::{Digest, Sha1};
use sha2::Sha256;

use crate::obj::generate_random_string;
pub mod handshake;

pub const MYSQL_OLD_PASSWORD_PLUGIN_NAME: &'static str = "mysql_old_password";
pub const MYSQL_NATIVE_PASSWORD_PLUGIN_NAME: &'static str = "mysql_native_password";
pub const CACHING_SHA2_PASSWORD_PLUGIN_NAME: &'static str = "caching_sha2_password";
pub const SHA256_PASSWORD_PLUGIN_NAME: &'static str = "sha256_password";
pub const MYSQL_CLEAR_PASSWORD_PLUGIN_NAME: &'static str = "mysql_clear_password";
pub const ED25519_PLUGIN_NAME: &'static str = "client_ed25519";
// dummy_fallback_auth 会作为 “fallback”（降级）选项
pub const DUMMY_FALLBACK_AUTH: &'static str = "dummy_fallback_auth";

pub const SCRAMBLE_BUFFER_SIZE: usize = 20;
pub const AUTH_PLUGIN_ORDER: [&str; 4] = [
    CACHING_SHA2_PASSWORD_PLUGIN_NAME,
    // SHA256_PASSWORD_PLUGIN_NAME,
    MYSQL_NATIVE_PASSWORD_PLUGIN_NAME,
    MYSQL_CLEAR_PASSWORD_PLUGIN_NAME,
    MYSQL_OLD_PASSWORD_PLUGIN_NAME,
];

//
pub const CRYPT_SALT_LENGTH: usize = 20;
pub const SALT_LENGTH: usize = CRYPT_SALT_LENGTH;
// auth/i_sha2_password.h
pub const SHA256_DIGEST_LENGTH: usize = 43;
#[allow(unused)]
pub const STORED_SHA256_DIGEST_LENGTH: usize = SHA256_DIGEST_LENGTH;
pub const ITERATION_LENGTH: usize = 3;
#[allow(unused)]
pub const CRYPT_MAGIC_LENGTH: usize = 3;
#[allow(unused)]
pub const CRYPT_PARAM_LENGTH: usize = 13;
#[allow(unused)]
pub const SHA256_HASH_LENGTH: usize = 43;
#[allow(unused)]
pub const CRYPT_MAX_PASSWORD_SIZE: usize =
    CRYPT_SALT_LENGTH + SHA256_HASH_LENGTH + CRYPT_MAGIC_LENGTH + CRYPT_PARAM_LENGTH;

pub const DELIMITER: char = '$';

// 验证插件降级
pub fn auth_plugin_fallback(from_auth_plugin: &str) -> String {
    let mut is_current_auth_plugin = false;
    for s in AUTH_PLUGIN_ORDER {
        if is_current_auth_plugin {
            return s.to_string();
        }
        is_current_auth_plugin = s == from_auth_plugin;
    }
    MYSQL_NATIVE_PASSWORD_PLUGIN_NAME.to_string()
}

// 握手挑战值
#[derive(Debug)]
pub struct Scramble {
    data: BytesMut,
    scramble_1: [u8; 8],
    scramble_2: [u8; SCRAMBLE_BUFFER_SIZE - 8],
}

#[allow(unused)]
impl Scramble {
    #[allow(deprecated)]
    pub fn new() -> Self {
        let mut scramble_1 = [0u8; 8];
        rand::fill(&mut scramble_1);
        log::debug!("scramble_1: {:?}", scramble_1);

        let mut scramble_2 = [0u8; SCRAMBLE_BUFFER_SIZE - 8];
        rand::fill(&mut scramble_2);
        log::debug!("scramble_2: {:?}", scramble_2);

        let mut data = BytesMut::with_capacity(SCRAMBLE_BUFFER_SIZE);
        data.extend_from_slice(&scramble_1);
        data.extend_from_slice(&scramble_2);
        log::debug!("scramble_data: {:?}", data.to_vec());

        Self {
            data,
            scramble_1,
            scramble_2,
        }
    }

    pub fn scramble_1(&self) -> [u8; 8] {
        self.scramble_1
    }

    pub fn scramble_2(&self) -> [u8; SCRAMBLE_BUFFER_SIZE - 8] {
        self.scramble_2
    }

    pub fn data(&self) -> &BytesMut {
        &self.data
    }

    pub fn data_mut(&mut self) -> &mut BytesMut {
        &mut self.data
    }
}

fn sha1_1(bytes: impl AsRef<[u8]>) -> [u8; 20] {
    Sha1::digest(bytes).into()
}

fn sha1_2(bytes1: impl AsRef<[u8]>, bytes2: impl AsRef<[u8]>) -> [u8; 20] {
    let mut hasher = Sha1::new();
    hasher.update(bytes1.as_ref());
    hasher.update(bytes2.as_ref());
    hasher.finalize().into()
}

fn xor<T, U>(mut left: T, right: U) -> T
where
    T: AsMut<[u8]>,
    U: AsRef<[u8]>,
{
    left.as_mut()
        .iter_mut()
        .zip(right.as_ref().iter())
        .map(|(l, r)| *l ^= r)
        .last();
    left
}

// 验证密码
pub fn scramble_native(
    nonce: &[u8],
    mut authentication_string: String,
    scramble_buf: &[u8],
    plugin: &String,
) -> bool {
    if scramble_buf.is_empty() {
        return false;
    }

    let auth_plugin = AuthPlugin::from_bytes(plugin.as_bytes());
    if auth_plugin != AuthPlugin::MysqlNativePassword {
        log::debug!(
            "Client auth_plugin is mysql_native_password, but server auth_plugin is {}",
            plugin
        );
        return false;
    }

    if authentication_string.starts_with("*") {
        authentication_string = authentication_string[1..].to_string()
    }

    if authentication_string.is_empty() {
        return false;
    }

    let mut sha1_2_value = [0u8; 20];
    if let Err(e) = hex::decode_to_slice(&authentication_string, &mut sha1_2_value) {
        log::error!(
            "User authentication_string {:?} decode error: {:?}",
            authentication_string,
            e
        );
        return false;
    }

    let sha1_3_value = sha1_2(nonce, sha1_2_value);
    let mut sha1_1_value = vec![0u8; sha1_3_value.len()];
    for i in 0..sha1_3_value.len() {
        sha1_1_value[i] = scramble_buf[i] ^ sha1_3_value[i];
    }

    let data = sha1_1(&sha1_1_value);

    log::debug!(
        "sha1_2_value: {:?}, sha1_3_value: {:?}, sha1_1_value: {:?}, data: {:?}, compare_result:: {:?}",
        sha1_2_value,
        sha1_3_value,
        sha1_1_value,
        data,
        data == sha1_2_value
    );

    data == sha1_2_value
}

fn to_u8_32(bytes: impl AsRef<[u8]>) -> [u8; 32] {
    let mut out = [0; 32];
    out[..].copy_from_slice(bytes.as_ref());
    out
}

pub fn sha256_1(bytes: impl AsRef<[u8]>) -> [u8; 32] {
    let mut hasher = Sha256::default();
    hasher.update(bytes.as_ref());
    to_u8_32(hasher.finalize())
}

pub fn sha256_2(bytes1: impl AsRef<[u8]>, bytes2: impl AsRef<[u8]>) -> [u8; 32] {
    let mut hasher = Sha256::default();
    hasher.update(bytes1.as_ref());
    hasher.update(bytes2.as_ref());
    to_u8_32(hasher.finalize())
}

/// MySQL 自定义 Base64 编码表（共 64 个字符）
const MYSQL_BASE64_TABLE: &[u8; 64] =
    b"./0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

#[allow(unused)]
/// 将 MySQL 自定义 Base64 字符串解码为原始字节
pub fn mysql_base64_decode(input: &str) -> Result<Vec<u8>, &'static str> {
    // 检查输入合法性（仅包含编码表中的字符）
    for &c in input.as_bytes() {
        if !MYSQL_BASE64_TABLE.contains(&c) {
            return Err("Invalid MySQL Base64 chars");
        }
    }

    let input_bytes = input.as_bytes();
    let mut output = Vec::new();
    let mut buffer = 0u32; // 用于存储 3 个字节的编码数据（24 位）
    let mut bits_remaining = 0;

    for &byte in input_bytes {
        // 查找当前字符在编码表中的索引（0-63）
        let idx = MYSQL_BASE64_TABLE
            .iter()
            .position(|&c| c == byte)
            .ok_or("Invalid MySQL Base64 chars")? as u32;

        // 将 6 位索引值加入缓冲区
        buffer = (buffer << 6) | idx;
        bits_remaining += 6;

        // 当缓冲区积累了 8 位（1 字节）以上时，提取字节
        while bits_remaining >= 8 {
            bits_remaining -= 8;
            // 从缓冲区高位提取 8 位
            let val = (buffer >> bits_remaining) as u8;
            output.push(val);
        }
    }

    Ok(output)
}

/// 将原始字节编码为 MySQL 自定义 Base64 字符串
pub fn mysql_base64_encode(input: &[u8]) -> String {
    let mut output = String::with_capacity((input.len() * 8 + 5) / 6); // 预计算容量
    let mut buffer = 0u32;
    let mut bits_remaining = 0;

    for &byte in input {
        buffer = (buffer << 8) | (byte as u32);
        bits_remaining += 8;

        // 每积累 6 位就输出一个字符
        while bits_remaining >= 6 {
            bits_remaining -= 6;
            let idx = (buffer >> bits_remaining) & 0x3F; // 取高 6 位
            output.push(MYSQL_BASE64_TABLE[idx as usize] as char);
        }
    }

    // 处理剩余的不足 6 位的部分
    if bits_remaining > 0 {
        buffer <<= 6 - bits_remaining; // 补 0
        let idx = buffer & 0x3F;
        output.push(MYSQL_BASE64_TABLE[idx as usize] as char);
    }

    output
}

fn caching_sha2_password_deserialize(authentication_string: &String) -> (String, String) {
    // Expected format
    // DELIMITER[digest_type]DELIMITER[iterations]DELIMITER[salt][digest]
    let mut digest_type = String::with_capacity(1);
    let mut iterations = String::with_capacity(ITERATION_LENGTH);
    let mut password_string = String::with_capacity(SALT_LENGTH + SHA256_DIGEST_LENGTH);

    for (idx, value) in authentication_string
        .split_terminator(DELIMITER)
        .enumerate()
    {
        match idx {
            1 => digest_type.push_str(value),
            2 => {
                iterations.push_str(value);
            }
            3 => {
                password_string.push_str(value);
            }
            _ => {}
        }
    }

    if digest_type != "A" {
        println!("Digest string is not in expected format. Missing digest type information.")
    }
    if iterations.len() != ITERATION_LENGTH {
        println!("Digest string is not in expected format. Invalid iteration count information.")
    }
    let (salt, digest) = password_string.split_at(SALT_LENGTH);
    if salt.len() != SALT_LENGTH {
        println!("Digest string is not in expected format. Invalid salt information.");
    }
    if digest.len() != SHA256_DIGEST_LENGTH {
        println!(
            "Digest string is not in expected format. Invalid digest length {}.",
            digest.len()
        );
    }
    (salt.to_owned(), digest.to_owned())
}

// 序列化caching_sha2_password
pub fn caching_sha2_password_serialize(password: &str) -> String {
    let salt = generate_random_string(SALT_LENGTH);

    let mut serialized_string = String::new();
    serialized_string.push(DELIMITER);
    serialized_string.push_str("A");
    serialized_string.push(DELIMITER);
    serialized_string.push_str("005");
    serialized_string.push(DELIMITER);
    serialized_string.push_str(&salt);
    serialized_string.push_str(&mysql_base64_encode(&sha256_2(
        sha256_1(sha256_1(password)),
        salt.as_bytes(),
    )));
    serialized_string
}

pub fn caching_sha2_password_auth(
    authentication_string: &String,
    scramble_buf: &[u8],
    plugin: &str,
) -> bool {
    if scramble_buf.is_empty() {
        return false;
    }

    if plugin != CACHING_SHA2_PASSWORD_PLUGIN_NAME && plugin != SHA256_PASSWORD_PLUGIN_NAME {
        log::error!(
            "Client auth_plugin is sha2_password, but server auth_plugin is {}",
            plugin
        );
        return false;
    }

    if authentication_string.is_empty() {
        return false;
    }

    let (salt, digest) = caching_sha2_password_deserialize(authentication_string);

    digest == mysql_base64_encode(&sha256_2(sha256_1(sha256_1(scramble_buf)), salt.as_bytes()))
}

// nonce: 20位挑战值
// authentication_string: 内存中的明文密码
// scramble_buf: 客户端传进来的32字节的密码
//
pub fn scramble_sha256(
    nonce: &[u8],
    authentication_string: &[u8],
    scramble_buf: &[u8],
    plugin: &String,
) -> bool {
    if scramble_buf.is_empty() {
        return false;
    }

    let auth_plugin = AuthPlugin::from_bytes(plugin.as_bytes());
    if auth_plugin != AuthPlugin::CachingSha2Password {
        log::error!(
            "Client auth_plugin is caching_sha2_password, but server auth_plugin is {}",
            plugin
        );
        return false;
    }

    if authentication_string.is_empty() {
        return false;
    }

    let value = xor(
        sha256_1(authentication_string),
        sha256_2(sha256_1(sha256_1(authentication_string)), nonce),
    );

    value == scramble_buf
}
