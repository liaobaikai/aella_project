use std::net::SocketAddr;

use anyhow::Result;
use bytes::{BufMut, BytesMut};
use mysql_async::consts::CapabilityFlags;
use mysql_common::{
    io::ParseBuf,
    misc::raw::{RawBytes, bytes::NullBytes},
    packets::{AuthPlugin, AuthSwitchRequest, HandshakeResponse, SqlState, SslRequest},
    proto::{MyDeserialize, MySerialize},
};
use rsa::{Oaep, RsaPrivateKey};
use sha1::Sha1;

use crate::{
    auth::{
        CACHING_SHA2_PASSWORD_PLUGIN_NAME, DUMMY_FALLBACK_AUTH, ED25519_PLUGIN_NAME,
        MYSQL_NATIVE_PASSWORD_PLUGIN_NAME, SHA256_PASSWORD_PLUGIN_NAME, Scramble,
        auth_plugin_fallback, caching_sha2_password_auth, scramble_native, scramble_sha256,
    },
    consts::Charset,
    global_locks::{USER_CACHING_SHA2_PASSWORD, next_connection_id},
    mysqld::server_status_flags,
    obj::get_user,
    packets::{ErrPacket, HandshakePacket, OkPacket, ServerError},
    variable::{VARIABLE_PROTOCOL_VERSION, sysvars},
};

pub fn server_capabilities() -> CapabilityFlags {
    let c = server_skip_ssl_capabilities();
    if sysvars().skip_ssl() {
        c
    } else {
        c | CapabilityFlags::CLIENT_SSL
    }
}

pub fn server_skip_ssl_capabilities() -> CapabilityFlags {
    CapabilityFlags::CLIENT_PROTOCOL_41
        | CapabilityFlags::CLIENT_PLUGIN_AUTH
        | CapabilityFlags::CLIENT_SECURE_CONNECTION
        | CapabilityFlags::CLIENT_CONNECT_WITH_DB
        | CapabilityFlags::CLIENT_TRANSACTIONS
        | CapabilityFlags::CLIENT_CONNECT_ATTRS
        | CapabilityFlags::CLIENT_DEPRECATE_EOF
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
enum AuthenticationPhase {
    // 开始验证
    Start,
    // 切换验证方式
    Switch,
    // dummy_fallback_auth
    // 插件降级
    Fallback,
    // 明文
    ClearPasswordAnswer,
    // 验证流程结束
    End,
}

pub struct Handshake {
    // 连接ID
    conn_id: u32,
    // 挑战值
    scramble: Scramble,
    // 客户端选项
    client_capabilities: CapabilityFlags,
    // 连接来源哪个IP
    from_addr: SocketAddr,
    // 验证阶段
    phase: AuthenticationPhase,
    // 访问用户
    user: String,
    // 当前的验证插件算法
    auth_plugin: String,
    // 客户端类型: libmariadb, libmysql
    _client_name: String,
    // caching_sha2_password&sha256_password公钥和私钥
    // 私钥可以直接验证
    priv_key: RsaPrivateKey,
    // 公钥主要是为了传输给客户端
    pub_key_pem: String,
}

impl Handshake {
    pub fn new(from_addr: SocketAddr, priv_key: RsaPrivateKey, pub_key_pem: String) -> Self {
        Self {
            conn_id: next_connection_id(),
            scramble: Scramble::new(),
            client_capabilities: CapabilityFlags::empty(),
            from_addr,
            phase: AuthenticationPhase::Start,
            user: String::new(),
            auth_plugin: sysvars().default_authentication_plugin().clone(),
            _client_name: "libmysql".to_owned(),
            priv_key,
            pub_key_pem,
        }
    }

    pub fn scramble(&self) -> &[u8] {
        &self.scramble.data
    }

    pub fn conn_id(&self) -> u32 {
        self.conn_id
    }

    pub fn user(&self) -> &String {
        &self.user
    }

    pub fn _client_name(&self) -> &String {
        &self._client_name
    }

    pub fn from_ipaddr(&self) -> String {
        format!("{}:{}", self.from_addr.ip(), self.from_addr.port())
    }

    pub fn from_ip(&self) -> String {
        format!("{}", self.from_addr.ip())
    }

    #[allow(unused)]
    pub fn client_capabilities(&self) -> &CapabilityFlags {
        &self.client_capabilities
    }

    pub fn init_plain_packet(&mut self) -> BytesMut {
        let auth_plugin = AuthPlugin::from_bytes(self.auth_plugin.as_bytes());
        let sysversion = { sysvars().version().clone() };
        let packet = HandshakePacket::new(
            VARIABLE_PROTOCOL_VERSION,
            sysversion.as_bytes(),
            self.conn_id,
            self.scramble.scramble_1,
            Some(&self.scramble.scramble_2),
            server_capabilities(),
            Charset::LATIN1_SWEDISH_CI as u8,
            server_status_flags(),
            auth_plugin.as_bytes().into(),
        );

        let mut src = BytesMut::new();
        let mut buf: Vec<u8> = Vec::new();
        packet.serialize(&mut buf);
        src.extend_from_slice(&buf);
        src
    }

    // 解析并验证客户端返回的握手包：
    // Client then returns Protocol::HandshakeResponse:
    // Option<bool> = None -> empty_pass
    // Option<bool> = false -> auth_failed
    // Option<bool> = true -> auth_pass
    pub fn auth(&mut self, input: &mut BytesMut, data: &mut Vec<u8>) -> Result<Option<bool>> {
        let resp = HandshakeResponse::deserialize((), &mut ParseBuf(&input))?;

        log::debug!("resp: {:?}", resp);
        log::debug!("client_capabilities: {:?}", resp.capabilities());
        log::debug!("connect_attributes: {:?}", resp.connect_attributes());
        if let Some(attrs) = resp.connect_attributes() {
            if let Some(value) = attrs.get("_client_name") {
                self._client_name = value.clone();
            }
        }
        self.client_capabilities.insert(resp.capabilities());

        // 默认空密码
        let mut valid_pass = None;
        let username = String::from_utf8_lossy(resp.user()).to_string();
        let user = match get_user(username.clone()) {
            Some(user) => user,
            None => return Ok(Some(false)),
        };
        self.user = username.clone();
        log::debug!("auth_plugin: {:?}", resp.auth_plugin());
        if resp
            .capabilities()
            .contains(CapabilityFlags::CLIENT_PLUGIN_AUTH)
        {
            if let Some(plugin) = resp.auth_plugin() {
                let pass = match plugin {
                    AuthPlugin::MysqlNativePassword => {
                        //
                        if resp.scramble_buf().is_empty() {
                            // data.put_u8(0xFE);
                            log::debug!("Scramble_buf is empty, switch");
                            self.phase = AuthenticationPhase::Switch;
                            false
                        } else {
                            let valid = scramble_native(
                                self.scramble(),
                                user.password().to_owned(),
                                resp.scramble_buf(),
                                &user.plugin(),
                            );
                            self.phase = AuthenticationPhase::End;
                            valid
                        }
                    }
                    AuthPlugin::CachingSha2Password => {
                        log::debug!("scramble: {:?}", self.scramble());
                        log::debug!("scramble_buf: {:?}", resp.scramble_buf());
                        // 1，需要内存找到密码

                        let user_cache_password = {
                            // 获取锁
                            let user_caching_password = USER_CACHING_SHA2_PASSWORD.read();
                            match user_caching_password.get(&self.user.clone()) {
                                Some(v) => Some(v.to_owned()),
                                _ => None,
                            }
                            // 释放锁
                        };

                        if let Some(plain_password) = user_cache_password {
                            // Mariadb部分版本不支持CachingSha2Password
                            if self._client_name != "libmariadb" {
                                // 有密码的时候，密码验证情况
                                return Ok(Some(scramble_sha256(
                                    self.scramble(),
                                    plain_password.as_bytes(),
                                    resp.scramble_buf(),
                                    user.plugin(),
                                )));
                            }

                            // mysql from 12.0.2-MariaDB, client 15.2 for osx10.19 (x86_64)
                            // mysql -uroot -pxxxxx -P8082 --ssl-ca=/Users/lbk/aella/ssl/ca.pem -h127.0.0.1
                            // mariadb客户端 scramble_buf 有密码，但后面还是会传一个明文密码过来
                            data.put_u8(0x04);
                            self.phase = AuthenticationPhase::ClearPasswordAnswer;
                        } else {
                            // 2，从内存找不到密码
                            // 0x03 value means success authentication.
                            // 0x04 value means continue.
                            data.put_u8(0x04);
                            self.phase = AuthenticationPhase::ClearPasswordAnswer;
                        }

                        false
                    }
                    AuthPlugin::MysqlClearPassword => {
                        // 明文
                        log::debug!("scramble: {:?}", self.scramble());
                        log::debug!("scramble_buf: {:?}", resp.scramble_buf());
                        let plain_password: RawBytes<NullBytes> =
                            ParseBuf(&resp.scramble_buf()).parse(())?;
                        log::trace!("plain_password: {:?}", plain_password.as_str());
                        self.phase = AuthenticationPhase::End;

                        *user.authentication_string() == plain_password.as_str()
                    }

                    AuthPlugin::MysqlOldPassword | AuthPlugin::Ed25519 | AuthPlugin::Parsec => {
                        log::error!("Auth plugin {} is not supported", ED25519_PLUGIN_NAME);
                        false
                    }
                    AuthPlugin::Sha256Password => {
                        // MariaDB 12+
                        // 直接验证
                        // scramble_buf收到就是明文
                        let plain_password: RawBytes<NullBytes> =
                            ParseBuf(&resp.scramble_buf()).parse(())?;
                        return Ok(Some(caching_sha2_password_auth(
                            user.authentication_string(),
                            plain_password.as_bytes(),
                            SHA256_PASSWORD_PLUGIN_NAME,
                        )));
                    }
                    AuthPlugin::Other(name) => {
                        let auth_plugin_data = String::from_utf8_lossy(name);
                        if auth_plugin_data == DUMMY_FALLBACK_AUTH {
                            // 切换到 old_password_plugin
                            // data.put_u8(0xFE);
                            log::info!("Auth plugin switch to {}", auth_plugin_data);
                            self.phase = AuthenticationPhase::Fallback;
                        } else if auth_plugin_data == SHA256_PASSWORD_PLUGIN_NAME {
                            // MariaDB 12+
                            if self.auth_plugin == SHA256_PASSWORD_PLUGIN_NAME {
                                // 直接验证
                                // scramble_buf收到就是明文
                                let plain_password: RawBytes<NullBytes> =
                                    ParseBuf(&resp.scramble_buf()).parse(())?;
                                return Ok(Some(caching_sha2_password_auth(
                                    user.authentication_string(),
                                    plain_password.as_bytes(),
                                    SHA256_PASSWORD_PLUGIN_NAME,
                                )));
                            } else if self.auth_plugin == CACHING_SHA2_PASSWORD_PLUGIN_NAME {
                                // 切换验证方式
                                self.phase = AuthenticationPhase::Switch;
                            } else {
                                log::error!(
                                    "Auth plugin {} is not supported, client auth plugin is {}",
                                    self.auth_plugin,
                                    auth_plugin_data
                                );
                            }
                        } else {
                            log::error!("Other Auth plugin {} is not supported", auth_plugin_data);
                        }
                        false
                    }
                };

                // 空密码，但是认证成功，通过
                valid_pass = if pass {
                    Some(pass)
                } else {
                    //
                    if resp.scramble_buf().len() > 0 {
                        Some(pass)
                    } else {
                        None
                    }
                };
            }
        } else {
            // 普通的验证方式 mysql-5.5.0-m2
            // 经过mysql password("123456") => *6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9,因此判定这个默认的验证方式是AuthPlugin::MysqlNativePassword
            // CLIENT_LONG_PASSWORD
            // log::debug!("scramble_buf: {:?}", resp.scramble_buf())
            //
            let valid = scramble_native(
                self.scramble(),
                user.password().clone(),
                resp.scramble_buf(),
                &MYSQL_NATIVE_PASSWORD_PLUGIN_NAME.to_owned(),
            );
            self.phase = AuthenticationPhase::End;

            valid_pass = if valid {
                Some(valid)
            } else {
                //
                if resp.scramble_buf().len() > 0 {
                    Some(valid)
                } else {
                    None
                }
            };
        }
        Ok(valid_pass)
    }

    // 是否为SSLRequest请求包
    pub fn like_ssl_request(&mut self, input: &BytesMut) -> Option<SslRequest> {
        if !server_capabilities().contains(CapabilityFlags::CLIENT_SSL) {
            return None;
        }
        let ssl_req = match SslRequest::deserialize((), &mut ParseBuf(&input)) {
            Ok(ssl_req) => ssl_req,
            Err(e) => {
                log::error!("Is not a SslRequest, {:?}", e);
                return None;
            }
        };
        self.client_capabilities.insert(ssl_req.capabilities());
        log::debug!("ssl_req: {:?}", ssl_req);
        Some(ssl_req)
    }

    // 验证后并返回响应包
    pub async fn auth_with_response(&mut self, input: &mut BytesMut) -> Result<(bool, BytesMut)> {
        let mut data = vec![];
        let mut valid_pass = None;

        match self.phase {
            AuthenticationPhase::Start => {
                // 普通算法验证流程
                valid_pass = self.auth(input, &mut data)?;
                match valid_pass {
                    Some(false) if !data.is_empty() => {
                        //
                    }
                    Some(false) | None => match self.phase {
                        AuthenticationPhase::Switch | AuthenticationPhase::Fallback => {
                            // AuthenticationPhase::Switch通过客户端--default-auth=mysql_native_password指定
                            // AuthenticationPhase::Fallback低版本mariadb客户端访问
                            if self
                                .client_capabilities
                                .contains(CapabilityFlags::CLIENT_PLUGIN_AUTH)
                            {
                                data.clear();
                                self.auth_plugin = auth_plugin_fallback(&self.auth_plugin);
                                AuthSwitchRequest::new(
                                    self.auth_plugin.as_bytes(),
                                    self.scramble(),
                                )
                                .serialize(&mut data);
                            }
                            data.put_u8(0xFE);
                        }
                        _ => {
                            ErrPacket::Error(ServerError::new(
                                1045,
                                Some(SqlState::new(*b"28000")),
                                format!(
                                    "Access denied for user '{}'@'{}' (using password: {})",
                                    // "Access denied for user '{}'@'{}' (using password: {}) \n{} default_authentication_plugin={}",
                                    &self.user,
                                    self.from_addr.to_string(),
                                    if valid_pass.is_none() { "NO" } else { "YES" },
                                    // sysvars().version_comment(),
                                    // sysvars().default_authentication_plugin()
                                )
                                .as_bytes(),
                                self.client_capabilities,
                            ))
                            .serialize(&mut data);
                        }
                    },
                    Some(true) => {
                        OkPacket::new(
                            0,
                            0,
                            server_status_flags(),
                            0,
                            String::new().as_bytes(),
                            String::new().as_bytes(),
                            self.client_capabilities,
                            false,
                        )
                        .serialize(&mut data);
                        // 验证结束
                        self.phase = AuthenticationPhase::End;
                    }
                }
            }

            AuthenticationPhase::ClearPasswordAnswer => {
                if input.len() == 1 && input.first() == Some(&0x02) {
                    // Public key request
                    // byte<1> fixed 0x02 value.
                    data.clear();

                    // Public key response
                    // byte<1> fixed 0x01 value.
                    // byte public key data.
                    data.put_u8(0x01);
                    // data.extend_from_slice(include_bytes!("../../ssl/public_key.pem"));
                    data.extend_from_slice(&self.pub_key_pem.as_bytes());
                } else {
                    // 客户端通过指定参数： --server-public-key-path=/tmp/public_key.pem
                    // 如果不是ssl的话，那这时候不是明文
                    let password = if input.last() == Some(&0) {
                        // 明文
                        let plain_password: RawBytes<NullBytes> = ParseBuf(&input).parse(())?;
                        log::trace!("plain_password: {:?}", plain_password.as_str());
                        plain_password.as_str().to_string()
                    } else {
                        // RSA密文
                        match self.priv_key.decrypt(Oaep::new::<Sha1>(), &input) {
                            Ok(mut raw) => {
                                for (i, byte) in raw.iter_mut().enumerate() {
                                    *byte ^= self.scramble.data()[i % self.scramble.data().len()];
                                }
                                let plain_password: RawBytes<NullBytes> =
                                    ParseBuf(&raw).parse(())?;
                                log::trace!("plain_password: {:?}", plain_password.as_str());
                                plain_password.as_str().to_string()
                            }
                            Err(e) => {
                                log::error!("priv_key.decrypt error: {}", e);
                                String::new()
                            }
                        }
                    };

                    //
                    let user = get_user(self.user.clone()).unwrap();
                    let valid = caching_sha2_password_auth(
                        user.authentication_string(),
                        password.as_bytes(),
                        user.plugin(),
                    );
                    if valid {
                        valid_pass = Some(true);
                        OkPacket::new(
                            0,
                            0,
                            server_status_flags(),
                            0,
                            String::new().as_bytes(),
                            String::new().as_bytes(),
                            self.client_capabilities,
                            false,
                        )
                        .serialize(&mut data);
                        // 将 plain_password 写入内存
                        {
                            USER_CACHING_SHA2_PASSWORD
                                .write()
                                .insert(self.user.clone(), password);
                        }
                    } else {
                        valid_pass = Some(false);
                        ErrPacket::Error(ServerError::new(
                            1045,
                            Some(SqlState::new(*b"28000")),
                            format!(
                                "Access denied for user '{}'@'{}' (using password: {})",
                                &self.user,
                                self.from_addr.ip(),
                                if password.is_empty() { "NO" } else { "YES" }
                            )
                            .as_bytes(),
                            self.client_capabilities,
                        ))
                        .serialize(&mut data);
                    }
                    // 验证结束
                    self.phase = AuthenticationPhase::End;
                }
            }

            AuthenticationPhase::Switch | AuthenticationPhase::Fallback => {
                // AuthenticationPhase::Switch通过客户端--default-auth=mysql_native_password指定
                // AuthenticationPhase::Fallback低版本mariadb客户端访问
                log::debug!("auth_plugin: {:?}", self.auth_plugin);
                log::debug!("scramble: {:?}", self.scramble());
                log::debug!("scramble_buf: {:?}", input);

                // 不支持空密码，不安全
                // 仍然收到空密码的话，那就可能用户-p参数根本没指定
                let user = get_user(self.user.clone()).unwrap();
                let res = !input.is_empty()
                    & scramble_native(
                        self.scramble(),
                        user.password().clone(),
                        input,
                        &self.auth_plugin,
                    );
                valid_pass = Some(res);

                data.clear();
                if res {
                    OkPacket::new(
                        0,
                        0,
                        server_status_flags(),
                        0,
                        String::new().as_bytes(),
                        String::new().as_bytes(),
                        self.client_capabilities,
                        false,
                    )
                    .serialize(&mut data);
                } else {
                    ErrPacket::Error(ServerError::new(
                        1045,
                        Some(SqlState::new(*b"28000")),
                        format!(
                            "Access denied for user '{}'@'{}' (using password: {})",
                            &self.user,
                            self.from_addr.ip(),
                            if input.is_empty() { "NO" } else { "YES" }
                        )
                        .as_bytes(),
                        self.client_capabilities,
                    ))
                    .serialize(&mut data);
                }

                self.phase = AuthenticationPhase::End;
            }

            _ => {}
        }

        log::debug!("phase: {:?}, valid_pass: {:?}", self.phase, valid_pass);
        let mut buffer = BytesMut::with_capacity(data.len());
        buffer.extend_from_slice(&data);
        input.clear();
        Ok((valid_pass == Some(true), buffer))
    }
}
