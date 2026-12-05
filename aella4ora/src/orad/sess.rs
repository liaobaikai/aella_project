use std::env;

use anyhow::anyhow;
use oracle_common::{
    consts::{ProtoVersion, VerifierType}, flags::AuthMode, io::{MyDeserialize, ParseBuf}, pwd::{
        PasswordFile, PasswordFileEntry, crypto::{
            decrypt_cbc_128, decrypt_cbc_192, decrypt_cbc_256, encrypt_cbc_128, encrypt_cbc_192, encrypt_cbc_256_pkcs7, generate_10g_combo_key, generate_10g_password_hash, generate_11g_combo_key, generate_11g_password_hash, generate_12c_combo_key, generate_12c_password_hash, generate_globally_unique_dbid, generate_pbkdf2_csk_salt, generate_session_key_part, generate_vfr_data_11g, generate_vfr_data_12c,
        },
    },
};

use crate::{
    debug,
    error::{Error, Result},
    info,
    orad::io::common::{read_pwd_file_for_10g, read_remote_pwd_file},
};

fn remove_padding(mut password: Vec<u8>) -> Vec<u8> {
    if password.is_empty() {
        return password;
    }

    let pad = *password.last().unwrap() as usize;
    if pad == 0 || pad > 16 || password.len() < pad {
        return password;
    }

    let start = password.len() - pad;
    if password[start..].iter().any(|&b| b as usize != pad) {
        return password;
    }

    password.truncate(start);
    password
}

// 对标 oracle 的 UserEnv 环境变量
#[derive(Debug, Default)]
#[allow(unused)]
pub struct UserEnv {
    pub cdb_name: Option<String>,
    pub con_name: Option<String>,
    pub is_application_root: Option<String>,

    // 用户 / 权限
    pub session_user: Option<String>,
    pub session_userid: Option<String>,
    pub current_user: Option<String>,
    pub current_userid: Option<String>,
    pub isdba: Option<String>,
    pub isoper: Option<String>,
    pub proxy_user: Option<String>,
    pub proxy_userid: Option<String>,
    pub authentication_type: Option<String>,
    pub authentication_method: Option<String>,
    pub authenticated_identity: Option<String>,
    pub identification_type: Option<String>,

    // 客户端 / 网络
    pub host: Option<String>,
    pub os_user: Option<String>,
    pub ip_address: Option<String>,
    pub network_protocol: Option<String>,
    pub terminal: Option<String>,
    pub client_info: Option<String>,
    pub client_identifier: Option<String>,

    // 数据库 / 实例
    pub db_name: Option<String>,
    pub db_domain: Option<String>,
    pub db_unique_name: Option<String>,
    pub instance: Option<String>,
    pub instance_name: Option<String>,

    // 会话 / schema
    pub sessionid: Option<String>,
    pub current_schema: Option<String>,
    pub current_schemaid: Option<String>,
    pub language: Option<String>,
    pub lang: Option<String>,
    pub nls_territory: Option<String>,
    pub nls_currency: Option<String>,
    pub nls_date_format: Option<String>,
    pub nls_date_language: Option<String>,
    pub nls_sort: Option<String>,

    // 审计 / 应用上下文
    pub entryid: Option<String>,
    pub module: Option<String>,
    pub action: Option<String>,
    pub bg_job_id: Option<String>,
    pub fg_job_id: Option<String>,
    pub authentication_data: Option<String>,
}

#[derive(Debug)]
pub struct Session {
    // Session ID
    session_id: u32,

    // session_key_part_a (server) + session_key_part_b (client)
    combo_key: Option<Vec<u8>>,
    //
    // Server session key
    session_key_part_a: Vec<u8>,

    // Username
    pub user: String,

    pub session_key_part_b: Option<Vec<u8>>,

    is_init_password_hash: bool,
    pub password_hash_10: [u8; 16],
    pub password_hash_11: [u8; 24],
    pub password_hash_12: [u8; 32],

    /// Verifier data / Salt
    /// 10G:  0B
    /// 11G: 10B
    /// 12C: 16B
    pub auth_vfr_data_11: [u8; 10],
    pub auth_vfr_data_12: [u8; 16],

    /// PBKDF2 CSK salt (for 12c)
    pub auth_pbkdf2_csk_salt: [u8; 16],
    /// Globally unique database ID
    pub auth_globally_unique_dbid: [u8; 16],

    /// PBKDF2 VGEN count (iterations for password key derivation)
    pub auth_pbkdf2_vgen_count: u32,
    /// PBKDF2 SDER count (iterations for combo key derivation)
    pub auth_pbkdf2_sder_count: u32,

    pub is_logon_denied: bool,
    pub is_authentication: bool,
    pub auth_mode: AuthMode,

    version: ProtoVersion,

    pub logoff: bool,

    pub user_env: UserEnv,
}

impl Session {
    pub fn new(session_id: u32, user: String, auth_mode: AuthMode, version: ProtoVersion) -> Self {
        let mut user_env = UserEnv::default();
        user_env.cdb_name = Some("AELLACDB".to_string());
        user_env.con_name = Some("CDB$ROOT".to_string());
        user_env.is_application_root = Some("NO".to_string());
        user_env.isdba = Some(if auth_mode.contains(AuthMode::LOGON_SYSDBA) { "TRUE".to_string() } else { "FALSE".to_string() }) ;
        user_env.isoper = Some(if auth_mode.contains(AuthMode::LOGON_SYSOPER) { "TRUE".to_string() } else { "FALSE".to_string() }) ;
        user_env.lang = env::var("LANG").ok();
        user_env.os_user = env::var("USER").ok();
        user_env.session_user = Some(user.clone());
        user_env.sessionid = Some(session_id.to_string());
        user_env.current_user = Some(user.clone());
        user_env.authenticated_identity = Some(user.clone());

        Self {
            session_id,
            combo_key: None,
            user: user.to_uppercase(),
            session_key_part_a: generate_session_key_part(64),
            session_key_part_b: None,
            is_init_password_hash: false,
            password_hash_10: [0u8; 16],
            password_hash_11: [0u8; 24],
            password_hash_12: [0u8; 32],
            auth_vfr_data_11: generate_vfr_data_11g(),
            auth_vfr_data_12: generate_vfr_data_12c(),
            auth_pbkdf2_csk_salt: generate_pbkdf2_csk_salt(),
            auth_globally_unique_dbid: generate_globally_unique_dbid(),
            auth_pbkdf2_vgen_count: 4096,
            auth_pbkdf2_sder_count: 3,
            is_logon_denied: false,
            is_authentication: false,
            auth_mode,
            version,
            logoff: false,
            user_env,
        }
    }

    pub fn is_sysdba(&self) -> bool {
        self.auth_mode.contains(AuthMode::LOGON_SYSDBA)
    }

    pub fn is_sysoper(&self) -> bool {
        self.auth_mode.contains(AuthMode::LOGON_SYSOPER)
    }

    pub fn encode_auth_vfr_data(&self) -> String {
        if self.version > ProtoVersion::VERSION_11G {
            hex::encode_upper(&self.auth_vfr_data_12)
        } else if self.version == ProtoVersion::VERSION_11G {
            hex::encode_upper(&self.auth_vfr_data_11)
        } else {
            String::new()
        }
    }

    // 12c+ only
    pub fn encode_auth_pbkdf2_csk_salt(&self) -> String {
        hex::encode_upper(self.auth_pbkdf2_csk_salt)
    }

    // 11g+ only
    pub fn encode_auth_globally_unique_dbid(&self) -> String {
        hex::encode_upper(self.auth_globally_unique_dbid)
    }

    // 12c+ only
    pub fn encode_auth_pbkdf2_vgen_count(&self) -> String {
        self.auth_pbkdf2_vgen_count.to_string()
    }

    // 12c+ only
    pub fn encode_auth_pbkdf2_sder_count(&self) -> String {
        self.auth_pbkdf2_sder_count.to_string()
    }

    pub fn verifier_type(&self) -> VerifierType {
        if self.version > ProtoVersion::VERSION_11G {
            VerifierType::V12C
        } else if self.version == ProtoVersion::VERSION_11G {
            VerifierType::V11G2
        } else {
            VerifierType::V10G2
        }
    }

    pub fn generate_password_hash(&mut self, password: &str) -> Vec<u8> {
        if self.version > ProtoVersion::VERSION_11G {
            // 12C+
            generate_12c_password_hash(password.as_bytes(), &self.auth_vfr_data_12, self.auth_pbkdf2_vgen_count)
        } else if self.version == ProtoVersion::VERSION_11G {
            // 11G
            generate_11g_password_hash(password.as_bytes(), &self.auth_vfr_data_11)
        } else {
            // 10G
            generate_10g_password_hash(&self.user, password)
        }
    }

    pub fn init_password_hash(&mut self, password: &str) {
        let password_hash = self.generate_password_hash(password);
        if self.version > ProtoVersion::VERSION_11G {
            // 12C+
            self.password_hash_12[..].copy_from_slice(&password_hash);
        } else if self.version == ProtoVersion::VERSION_11G {
            // 11G
            self.password_hash_11[..].copy_from_slice(&password_hash);
        } else {
            // 10G
            self.password_hash_10[..].copy_from_slice(&password_hash);
        }
    }

    pub fn password_hash(&mut self) -> &[u8] {
        if self.version > ProtoVersion::VERSION_11G {
            // 12C+
            &self.password_hash_12[..]
        } else if self.version == ProtoVersion::VERSION_11G {
            // 11G
            &self.password_hash_11[..]
        } else {
            // 10G
            &self.password_hash_10[..]
        }
    }

    // Generate `session_key_part_a`
    pub async fn encrypt_session_key(&mut self, service_name: &str) -> Result<String> {
        debug!(self.session_id, "session_key_part_a: {:?}", self.session_key_part_a);

        // 客户端传过来的用户为空
        if !self.user.is_empty() {
            // 如果有密码文件，则解析密码文件获取 salt 和 password_hash
            // if !self.is_init_password_hash {
            self.init_local_auth_file(service_name).await?;
            // }

            if !self.is_init_password_hash {
                self.is_init_password_hash = true;
                let password = env::var("AELLA_SYS_PASSWORD").ok().unwrap_or_default();
                if !password.is_empty() && self.user.to_uppercase() == "SYS" {
                    info!(self.session_id, "Authenticate via environment variable: `AELLA_SYS_PASSWORD`");
                    debug!(self.session_id, "AELLA_SYS_PASSWORD=`{}`", password);
                    self.init_password_hash(&password);
                }
            }
        }

        Ok(hex::encode_upper(if self.version > ProtoVersion::VERSION_11G {
            // 12C+
            encrypt_cbc_256_pkcs7(&self.password_hash_12, &self.session_key_part_a).map_err(|e| Error::SessionKeyEncryptError(e.to_string()))?
        } else if self.version == ProtoVersion::VERSION_11G {
            // 11G
            // SHA-1 (20) + 4 zero bytes
            // self.session_key_part_a.truncate(48);
            encrypt_cbc_192(&self.password_hash_11, &self.session_key_part_a).map_err(|e| Error::SessionKeyEncryptError(e.to_string()))?
        } else {
            // 10G
            // 8 + 8 zero bytes
            encrypt_cbc_128(&self.password_hash_10, &self.session_key_part_a).map_err(|e| Error::SessionKeyEncryptError(e.to_string()))?
        }))
    }

    fn decrypt_session_key_part_b(&mut self) -> Result<Vec<u8>, anyhow::Error> {
        let Some(encrypt_session_key_part_b) = &self.session_key_part_b else {
            return Err(Error::MissKeyOnAuthPhaseTwo("AUTH_SESSKEY".to_string()).into());
        };

        Ok(if self.version > ProtoVersion::VERSION_11G {
            decrypt_cbc_256(&self.password_hash_12, encrypt_session_key_part_b)?
        } else if self.version == ProtoVersion::VERSION_11G {
            decrypt_cbc_192(&self.password_hash_11, &encrypt_session_key_part_b)?
        } else {
            decrypt_cbc_128(&self.password_hash_10, &encrypt_session_key_part_b)?
        })
    }

    fn generate_combo_key(&self, session_key_part_b: &[u8]) -> Vec<u8> {
        if self.version > ProtoVersion::VERSION_11G {
            generate_12c_combo_key(
                &self.session_key_part_a,
                session_key_part_b,
                &self.auth_pbkdf2_csk_salt,
                self.auth_pbkdf2_sder_count,
            )
        } else if self.version == ProtoVersion::VERSION_11G {
            generate_11g_combo_key(&self.session_key_part_a, &session_key_part_b)
        } else {
            generate_10g_combo_key(&self.session_key_part_a, &session_key_part_b)
        }
    }

    fn _decrypt_with_combo_key(&self, combo_key: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>, anyhow::Error> {
        Ok(if self.version > ProtoVersion::VERSION_11G {
            decrypt_cbc_256(combo_key, ciphertext)?
        } else if self.version == ProtoVersion::VERSION_11G {
            decrypt_cbc_192(combo_key, ciphertext)?
        } else {
            decrypt_cbc_128(combo_key, ciphertext)?
        })
    }

    pub fn encrypt_with_combo_key(&self, plaintext: &[u8]) -> Result<Vec<u8>, anyhow::Error> {
        let Some(ref combo_key) = self.combo_key else {
            return Err(anyhow!("Combo key not generated"));
        };

        Ok(if self.version > ProtoVersion::VERSION_11G {
            encrypt_cbc_256_pkcs7(combo_key, plaintext)?
        } else if self.version == ProtoVersion::VERSION_11G {
            encrypt_cbc_192(combo_key, plaintext)?
        } else {
            encrypt_cbc_128(combo_key, plaintext)?
        })
    }

    pub fn decrypt_with_combo_key(&self, ciphertext: &[u8]) -> Result<Vec<u8>, anyhow::Error> {
        let Some(ref combo_key) = self.combo_key else {
            return Err(anyhow!("Combo key not generated"));
        };
        self._decrypt_with_combo_key(combo_key, ciphertext)
    }

    // speedy key for 12c authentication
    // pub fn decrypt_speedy_key(&self, password: &str, ciphertext: &[u8]) -> Result<Vec<u8>, anyhow::Error> {
    //     // 
    //     let mut salt = self.auth_vfr_data_12.to_vec();
    //     salt.extend_from_slice(b"AUTH_PBKDF2_SPEEDY_KEY");
    //     let iterations = self.auth_pbkdf2_vgen_count;
    //     let password_key = pbkdf2_derive(password.as_bytes(), &salt, iterations, 64);

    // }

    //
    pub fn decrypt_password_data(&mut self, encrypt_auth_password: &[u8]) -> Result<Vec<u8>, anyhow::Error> {
        let session_key_part_b = self.decrypt_session_key_part_b()?;
        let combo_key = self.generate_combo_key(&session_key_part_b);
        debug!(self.session_id, "combo_key: {:?}", combo_key);
        let password_data = self._decrypt_with_combo_key(&combo_key, encrypt_auth_password)?;
        self.session_key_part_b = Some(session_key_part_b);
        self.combo_key = Some(combo_key);
        debug!(self.session_id, "password_data: {:?}", password_data);
        Ok(remove_padding(password_data))
    }

    // 通过本地文件加载认证信息
    // 加载优先级:
    // orapw<ORACLE_SID> -> pwd<ORACLE_SID>
    async fn init_local_auth_file(&mut self, service_name: &str) -> Result<()> {
        let Some(buf) = read_remote_pwd_file(self.session_id, service_name).await? else {
            // 无 orapw<ORACLE_SID>文件
            if self.version == ProtoVersion::VERSION_10G {
                // 支持读取 pwd<ORACLE_SID> 文件
                let a = read_pwd_file_for_10g(self.session_id, service_name).await?;
                let Some(b) = a else {
                    return Ok(());
                };
                let password_hash = hex::decode(&b.trim()).map_err(|e| Error::PasswordHashHexDecodeError(e.to_string()))?;
                self.init_password_hash_10(password_hash)?;

                self.is_init_password_hash = true;
            }
            return Ok(());
        };

        let password_file = PasswordFile::deserialize((), &mut ParseBuf(&buf))?;
        debug!(self.session_id, "password_file: {:?}", password_file);
        for user_entry in &password_file.users {
            match user_entry {
                PasswordFileEntry::V10(en) => {
                    if !self.user.eq_ignore_ascii_case(&en.username_str()) {
                        continue;
                    }
                    let password_hash = en.password_hash().map_err(|e| Error::PasswordHashHexDecodeError(e.to_string()))?;
                    self.init_password_hash_10(password_hash)?;

                    self.is_init_password_hash = true;
                }
                PasswordFileEntry::V11(en) => {
                    if !self.user.eq_ignore_ascii_case(&en.username_str()) {
                        continue;
                    }

                    self.init_password_hash_10(en.password_hash().map_err(|e| Error::PasswordHashHexDecodeError(e.to_string()))?)?;
                    self.init_password_hash_11(en.password_hash_11g(), en.salt_11g())?;

                    self.is_init_password_hash = true;
                }
                PasswordFileEntry::V12(en) => {
                    if !self.user.eq_ignore_ascii_case(&en.username_str()) {
                        continue;
                    }

                    self.init_password_hash_11(en.password_hash_11g(), en.salt_11g())?;

                    // 32B:
                    if en.password_hash_12c().len() >= 32 {
                        self.password_hash_12[..32].copy_from_slice(&en.password_hash_12c()[..32]);
                    } else {
                        return Err(Error::InvalidPasswordHashLength(en.password_hash_12c().len()).into());
                    }
                    // 16B:
                    if en.salt_12c().len() == 16 {
                        self.auth_vfr_data_12[..].copy_from_slice(&en.salt_12c());
                    } else {
                        return Err(Error::InvalidPasswordSaltLength(en.salt_12c().len()).into());
                    }

                    self.is_init_password_hash = true;
                }
                PasswordFileEntry::Empty => {}
            }
        }

        Ok(())
    }

    fn init_password_hash_10(&mut self, password_hash: Vec<u8>) -> Result<(), Error> {
        // 16B: 8 + 8 zero bytes
        Ok(if password_hash.len() == 8 {
            self.password_hash_10[..8].copy_from_slice(&password_hash);
        } else {
            return Err(Error::InvalidPasswordHashLength(password_hash.len()));
        })
    }

    fn init_password_hash_11(&mut self, password_hash: Vec<u8>, salt: Vec<u8>) -> Result<(), Error> {
        // 24B: 20 + 4 zero bytes
        if password_hash.len() == 20 {
            self.password_hash_11[..20].copy_from_slice(&password_hash);
        } else {
            return Err(Error::InvalidPasswordHashLength(password_hash.len()));
        }
        // 10B:
        if salt.len() == 10 {
            self.auth_vfr_data_11[..10].copy_from_slice(&salt);
        } else {
            return Err(Error::InvalidPasswordSaltLength(salt.len()));
        }
        Ok(())
    }
}

// #[derive(Debug)]
// pub struct SessionManager<T: AsyncWrite + Unpin>(HashMap<u32, Session<T>>);
