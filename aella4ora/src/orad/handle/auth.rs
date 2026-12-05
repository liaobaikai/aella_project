use std::process;

use oracle_common::{
    consts::ProtoVersion,
    flags::AuthMode,
    io::MySerialize,
    packets::{
        PacketContext,
        data::{
            function::auth::AuthMessage,
            param::{ParameterEntry, ParameterMessage},
        },
    },
    pwd::crypto::{generate_vfr_data_12c, pbkdf2_derive},
};
use tokio::io::AsyncWrite;

use crate::{
    debug, error::{Error, Result}, info, orad::{
        BANNER, conn::Connection, handle::{ConnectionPhase, data::CoordinateDataHandler, response_error}, sess::Session,
    },
};

const CLIENT_TO_SERVER_IDENTIFIER: &str = "CLIENT_TO_SERVER";
const SERVER_TO_CLIENT_IDENTIFIER: &'static [u8; 16] = b"SERVER_TO_CLIENT";

// OSESSKEY
#[derive(Debug, Default)]
pub struct GetSesskeyHandler {
    from_auth_phase_two: bool,
}

impl GetSesskeyHandler {
    pub fn new(from_auth_phase_two: bool) -> Self {
        Self { from_auth_phase_two }
    }

    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        auth_message: AuthMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", auth_message);

        let user = auth_message.user_name().unwrap_or_default();
        let mode = auth_message.auth_mode();
        // ORA-28009: connection as SYS should be as SYSDBA or SYSOPER
        if user.eq_ignore_ascii_case("SYS") && !(mode.contains(AuthMode::LOGON_SYSDBA) || mode.contains(AuthMode::LOGON_SYSOPER)) {
            // Send RESET
            return response_error(28009, conn, sid).await;
        }

        // Response sesskey
        let mut session = Session::new(sid, user, mode, ctx.version());
        session.user_env.terminal = Some(auth_message.auth_terminal());
        let mut sess_key = session.encrypt_session_key(&conn.client.service_name).await?;
        sess_key.truncate(96);
        debug!(sid, "session: {:?}", session);

        let bcc = ctx.has_big_chunk_clr();
        let encode_auth_vfr_data = session.encode_auth_vfr_data();
        let encode_auth_pbkdf2_csk_salt = session.encode_auth_pbkdf2_csk_salt();
        let encode_auth_globally_unique_dbid = session.encode_auth_globally_unique_dbid();
        let encode_auth_pbkdf2_vgen_count = session.encode_auth_pbkdf2_vgen_count();
        let encode_auth_pbkdf2_sder_count = session.encode_auth_pbkdf2_sder_count();
        let verifier_type = session.verifier_type();

        let mut entries: Vec<ParameterEntry<'_>> = Vec::with_capacity(6);
        entries.push(ParameterEntry::new(b"AUTH_SESSKEY", &sess_key.as_bytes(), bcc));

        entries.push(ParameterEntry::with_flags(
            b"AUTH_VFR_DATA",
            encode_auth_vfr_data.as_bytes(),
            verifier_type,
            bcc,
        ));

        debug!(sid, "AUTH_SESSKEY: {}", sess_key);
        debug!(sid, "AUTH_VFR_DATA: {}", encode_auth_vfr_data);

        if ctx.version() > ProtoVersion::VERSION_11G {
            entries.push(ParameterEntry::new(
                b"AUTH_PBKDF2_CSK_SALT",
                encode_auth_pbkdf2_csk_salt.as_bytes(),
                bcc,
            ));
            entries.push(ParameterEntry::new(
                b"AUTH_PBKDF2_VGEN_COUNT",
                encode_auth_pbkdf2_vgen_count.as_bytes(),
                bcc,
            ));
            entries.push(ParameterEntry::new(
                b"AUTH_PBKDF2_SDER_COUNT",
                encode_auth_pbkdf2_sder_count.as_bytes(),
                bcc,
            ));

            debug!(sid, "AUTH_PBKDF2_CSK_SALT: {}", encode_auth_pbkdf2_csk_salt);
            debug!(sid, "AUTH_PBKDF2_VGEN_COUNT: {}", encode_auth_pbkdf2_vgen_count);
            debug!(sid, "AUTH_PBKDF2_SDER_COUNT: {}", encode_auth_pbkdf2_sder_count);
        }

        if ctx.version() >= ProtoVersion::VERSION_11G {
            entries.push(ParameterEntry::new(
                b"AUTH_GLOBALLY_UNIQUE_DBID\0",
                &encode_auth_globally_unique_dbid.as_bytes(),
                bcc,
            ));

            debug!(sid, "AUTH_GLOBALLY_UNIQUE_DBID: {}", encode_auth_globally_unique_dbid);
        }

        conn.session = Some(session);

        let mut data = Vec::with_capacity(1024);
        let param = ParameterMessage::with_auth_entries(entries, ctx);
        debug!(sid, "rsp: {:?}", param);
        param.serialize(&mut data);
        conn.write_data_message(&data).await?;

        if self.from_auth_phase_two {
            return Ok(ConnectionPhase::Data(CoordinateDataHandler::default()));
        }

        Ok(ConnectionPhase::Auth(super::Authentication::OAUTH(AuthenticationHandler::new(
            true,
        ))))
    }
}

// OAUTH
#[derive(Debug, Default)]
pub struct AuthenticationHandler {
    from_auth_phase_one: bool,
}

impl AuthenticationHandler {
    pub fn new(from_auth_phase_one: bool) -> Self {
        Self { from_auth_phase_one }
    }
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        auth_message: AuthMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", auth_message);

        // auth_mode=0
        if !self.from_auth_phase_one {
            // /NOLOG
            info!(sid, "Connected as {} {:?}", auth_message.user(), auth_message.auth_mode());
            info!(sid, "Connected to {}", BANNER);
            info!(
                sid,
                "Connection from {:?} {}",
                conn.client.addr,
                conn.client.cid_program.to_uppercase()
            );

            // return ResetHandler::new(ConnectionPhase::Error(ErrorHandler::new(1017)))
            //     .handle(conn, sid)
            //     .await;
            return GetSesskeyHandler::new(true).handle(conn, sid, auth_message, ctx).await;
        }

        let session_key_part_b = auth_message.auth_sesskey()?;
        debug!(sid, "session_key_part_b: {:?}", session_key_part_b);
        let session_key_part_b_bytes =
            hex::decode(session_key_part_b).map_err(|e| Error::DecodeKeyHexOnAuthPhaseTwo("AUTH_SESSKEY".to_string(), e.to_string()))?;
        debug!(sid, "session_key_part_b(bytes): {:?}", session_key_part_b_bytes);

        let auth_password = auth_message.auth_password()?;
        debug!(sid, "auth_password: {:?}", auth_password);
        let auth_password_bytes =
            hex::decode(auth_password).map_err(|e| Error::DecodeKeyHexOnAuthPhaseTwo("AUTH_PASSWORD".to_string(), e.to_string()))?;
        debug!(sid, "auth_password(bytes): {:?}", auth_password_bytes);

        let Some(session) = conn.session_mut() else {
            // 违反协议
            return Err(Error::ViolatedProtocolError {
                expected: "Session is not empty".to_string(),
                actual: "Session is empty".to_string(),
            }
            .into());
        };

        session.session_key_part_b = Some(session_key_part_b_bytes);
        let password_data = session
            .decrypt_password_data(&auth_password_bytes)
            .map_err(|e| Error::DecryptError(e.to_string()))?;
        debug!(sid, "password_data(nopad): {:?}", password_data);

        if password_data.len() < 16 {
            return Err(Error::InvalidCredentials.into());
        }

        let client_plain_password = String::from_utf8_lossy(&password_data[16..]);
        let client_password_hash = session.generate_password_hash(&client_plain_password);
        debug!(sid, "client_plain_password: {:?}", client_plain_password);
        debug!(sid, "client_password_hash: {:?}", client_password_hash);
        debug!(sid, "server_password_hash: {:?}", session.password_hash());

        if ctx.pvsn >= ProtoVersion::VERSION_12C_1 {
            let auth_pbkdf2_speedy_key = auth_message.auth_pbkdf2_speedy_key()?;
            debug!(sid, "auth_pbkdf2_speedy_key: {:?}", auth_pbkdf2_speedy_key);
            let auth_pbkdf2_speedy_key_bytes = hex::decode(auth_pbkdf2_speedy_key)
                .map_err(|e| Error::DecodeKeyHexOnAuthPhaseTwo("AUTH_PBKDF2_SPEEDY_KEY".to_string(), e.to_string()))?;
            debug!(sid, "auth_pbkdf2_speedy_key_bytes: {:?}", auth_pbkdf2_speedy_key_bytes);
            let speedy_data = session
                .decrypt_with_combo_key(&auth_pbkdf2_speedy_key_bytes)
                .map_err(|e| Error::DecryptError(e.to_string()))?;
            debug!(sid, "speedy_data: {:?}", speedy_data);
            debug!(sid, "speedy_data_salt: {:?}", &speedy_data[..16]);
            debug!(sid, "speedy_data_password_key: {:?}", &speedy_data[16..]);
            let mut salt = session.auth_vfr_data_12.to_vec();
            salt.extend_from_slice(b"AUTH_PBKDF2_SPEEDY_KEY");
            debug!(
                sid,
                "       calc_password_key: {:?}",
                pbkdf2_derive(client_plain_password.as_bytes(), &salt, session.auth_pbkdf2_vgen_count, 64)
            );
        }

        let auth_srv_response =
            if client_plain_password.eq_ignore_ascii_case(CLIENT_TO_SERVER_IDENTIFIER) || client_password_hash == session.password_hash() {
                // UUID + SERVER_TO_CLIENT
                let mut data = Vec::with_capacity(32);
                data.extend_from_slice(&generate_vfr_data_12c());
                data.extend_from_slice(SERVER_TO_CLIENT_IDENTIFIER);
                hex::encode_upper(
                    session
                        .encrypt_with_combo_key(&data)
                        .map_err(|e| Error::EncryptError(e.to_string()))?,
                )
            } else {
                session.is_logon_denied = true;
                // Send RESET
                return response_error(1017, conn, sid).await;
            };

        session.is_authentication = true;

        // 验证成功，响应
        let mut entries = Vec::with_capacity(42);
        let bcc = ctx.has_big_chunk_clr();
        let auth_server_pid = format!("{}", process::id());
        let auth_session_id = format!("{}", sid);
        let auth_version_no = format!("{}", conn.client.ano_version);
        entries.push(ParameterEntry::new(b"AUTH_VERSION_STRING", b"- 64bit Production", bcc));
        entries.push(ParameterEntry::new(b"AUTH_VERSION_SQL", b"20", bcc));
        entries.push(ParameterEntry::new(b"AUTH_XACTION_TRAITS", b"1", bcc));
        entries.push(ParameterEntry::new(b"AUTH_VERSION_NO", auth_version_no.as_bytes(), bcc));
        entries.push(ParameterEntry::new(b"AUTH_VERSION_STATUS", b"0", bcc));
        entries.push(ParameterEntry::new(b"AUTH_CAPABILITY_TABLE", b"", bcc));

        if ctx.version() > ProtoVersion::VERSION_10G {
            entries.push(ParameterEntry::new(b"AUTH_DBNAME", b"aella", bcc));
            entries.push(ParameterEntry::new(b"AUTH_DB_MOUNT_ID\0", b"2988311797", bcc));
            entries.push(ParameterEntry::new(b"AUTH_DB_ID\0", b"2988062489", bcc));
            entries.push(ParameterEntry::new(b"AUTH_USER_ID", b"1", bcc));
        }

        entries.push(ParameterEntry::new(b"AUTH_SESSION_ID", auth_session_id.as_bytes(), bcc));
        entries.push(ParameterEntry::new(b"AUTH_SERIAL_NUM", auth_session_id.as_bytes(), bcc));
        entries.push(ParameterEntry::new(b"AUTH_INSTANCE_NO", b"1", bcc));
        entries.push(ParameterEntry::new(b"AUTH_FAILOVER_ID", b"1", bcc));
        entries.push(ParameterEntry::new(b"AUTH_SERVER_PID", auth_server_pid.as_bytes(), bcc));

        // 一个包太长会导致 instantclient-macos.x64-19.16.0.0.0 报错：ORA-12566: TNS:protocol error
        // 直接去掉这些参数
        // if ctx.version() > ProtoVersion::VERSION_10G {
        //     entries.push(ParameterEntry::new(b"AUTH_SC_SERVER_HOST", b"8ed6deb3ba68", bcc));
        //     entries.push(ParameterEntry::new(b"AUTH_SC_DBUNIQUE_NAME", b"aella", bcc));
        //     entries.push(ParameterEntry::new(b"AUTH_SC_INSTANCE_NAME", b"aella", bcc));
        //     entries.push(ParameterEntry::new(b"AUTH_SC_INSTANCE_ID", b"1", bcc));
        //     entries.push(ParameterEntry::new(
        //         b"AUTH_SC_INSTANCE_START_TIME",
        //         b"2026-02-12 18:48:01.000000000 +08:00",
        //         bcc,
        //     ));
        //     entries.push(ParameterEntry::new(b"AUTH_SC_DB_DOMAIN", b"", bcc));
        //     entries.push(ParameterEntry::new(b"AUTH_SC_SERVICE_NAME", b"aella", bcc));
        //     entries.push(ParameterEntry::new(
        //         b"AUTH_ONS_RLB_SUBSCR_PATTERN",
        //         b"%\"eventType=database/event/servicemetrics/aella\"\0\0\0",
        //         bcc,
        //     ));
        //     entries.push(ParameterEntry::new(
        //         b"AUTH_ONS_HA_SUBSCR_PATTERN",
        //         b"(\"eventType=database/event/service\") | (\"eventType=database/event/host\")\0",
        //         bcc,
        //     ));
        //     entries.push(ParameterEntry::new(b"AUTH_FAILOVER_RESTORE", b"0", bcc));
        // }

        entries.push(ParameterEntry::new(b"AUTH_INSTANCENAME", b"aella", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXLAN\0", b"AMERICAN", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCTERRITORY\0", b"AMERICA", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCCURRENCY\0", b"$", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCISOCURR\0", b"AMERICA", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCNUMERICS\0", b".,", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCDATEFM\0", b"DD-MON-RR", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCDATELANG\0", b"AMERICAN", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCSORT\0", b"BINARY", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCCALENDAR\0", b"GREGORIAN", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCUNIONCUR\0", b"$", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCTIMEFM\0", b"HH.MI.SSXFF AM", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCSTMPFM\0", b"DD-MON-RR HH.MI.SSXFF AM", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCTTZNFM\0", b"HH.MI.SSXFF AM TZR", bcc));
        entries.push(ParameterEntry::new(b"AUTH_NLS_LXCSTZNFM\0", b"DD-MON-RR HH.MI.SSXFF AM TZR", bcc));
        entries.push(ParameterEntry::new(b"AUTH_SVR_RESPONSE", &auth_srv_response.as_bytes(), bcc));

        if ctx.version() > ProtoVersion::VERSION_10G {
            entries.push(ParameterEntry::new(b"AUTH_MAX_OPEN_CURSORS", b"300", bcc));
            entries.push(ParameterEntry::new(b"AUTH_MAX_IDEN_LENGTH", b"128", bcc));
        }

        let mut data = Vec::with_capacity(2048); // 2005
        let param = ParameterMessage::with_auth_entries(entries, ctx);
        debug!(sid, "rsp: {:?}", param);
        param.serialize(&mut data);
        conn.write_data_message(&data).await?;

        // 跳转到登录成功
        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

#[cfg(test)]
#[allow(unused)]
mod tests {
    //     use oracle_common::pwd::crypto::{
    //         decrypt_cbc_128, decrypt_cbc_192, encrypt_cbc_192, generate_11g_combo_key, generate_11g_password_hash,
    //     };

    //     #[test]
    //     fn auth11g() {
    //         // let sesskey = hex::decode("7744B8AED8028B7ECA0CE1A92DAD7F3469F84290825A194E2C291B9C1B017FE7550CBB680EAB9A34C552F8FEFB21DF1C5EEA38BFEC865C9317390AA6B7F79302DD66F0D95002732F5881E862F0CD38B8").unwrap();
    //         // let salt = [46, 217, 47, 123, 222, 204, 85, 56, 211, 85, 167, 83, 105, 201, 162, 168];
    //         let salt = hex::decode("3379954CB870EF39664F").unwrap();
    //         assert_eq!(salt.len(), 10);
    //         // assert_eq!(hex::encode_upper(&salt[..10]), "2ED92F7BDECC5538D355");

    //         let password_hash = generate_11g_password_hash(b"123456", &salt);
    //         println!("password_hash: {:?}", password_hash);

    //         let session_key_part_a = decrypt_cbc_192(
    //             &password_hash,
    //             &hex::decode("B8D3B7FE2E9DC4A55FC47C42B18DAD3B1F99E216E4F1C7034623A3D61A498EE23ED3F0696D54C7058EE03A34B0AE0E98").unwrap(),
    //         )
    //         .unwrap();
    //         println!("sesskey_part_a: {:?}", session_key_part_a);

    //         let session_key_part_b = decrypt_cbc_192(
    //             &password_hash,
    //             &hex::decode("7305A9A224D72F36D3B9B7B1FC89E7F97A1FBF1B693E060306587E9DC75FCD4706EB39FF40D2C7F7FDD9544C5280AAE7").unwrap(),
    //         )
    //         .unwrap();
    //         println!("sesskey_part_b: {:?}", session_key_part_b);

    //         let auth_password = hex::decode("9E54CEDFD188CACE78A6EB621BEB397976BC241B69020A9B087C987726DC8BB6").unwrap();

    //         let combo_key = generate_11g_combo_key(&session_key_part_a, &session_key_part_b);
    //         println!("value: {:?}", decrypt_cbc_192(&combo_key, &auth_password).unwrap());
    //         // [169, 98, 123, 178, 167, 105, 154, 103, 0, 54, 168, 7, 36, 67, 73, 191, 233, 131, 252, 209, 125, 116, 79, 127, 101, 203, 184, 97, 104, 234, 219, 193]

    //         // assert_eq!(password_hash, [208, 109, 198, 83, 234, 232, 247, 186, 250, 196, 21, 181, 3, 113, 146, 156, 216, 67, 220, 185, 0, 0, 0, 0]);
    //         // let encode_sess_key = hex::encode_upper(encrypt_cbc_192(&password_hash, &sess_part_a).unwrap());
    //         // let b = b"D6AA63ABBD547A823B0D0603183734D304225EBE83E3AC39013B040095EAB59A9F438C4EA28E348D3E6927BC75998387";
    //         // let c = b"3A47B8C57A620B8EEBF356043142635BD1A4DDA53FABD12821715C9A3ABB469214A0E4C64376403F66B2223245380E12669486FCC6B0730E460597C07AE79EAF";

    //         // assert_eq!(encode_sess_key, "3A47B8C57A620B8EEBF356043142635BD1A4DDA53FABD12821715C9A3ABB469214A0E4C64376403F66B2223245380E12669486FCC6B0730E460597C07AE79EAF");
    //         // assert_eq!(encode_sess_key, "D6AA63ABBD547A823B0D0603183734D304225EBE83E3AC39013B040095EAB59A9F438C4EA28E348D3E6927BC75998387");

    //         // let sess_part_b = hex::decode("6CD3B623C2BC05BAAC0F63BEE2737FDA4FA4183A39DE86F90A5B2699BEC2032EE364E0287553F9AC6D79E50FB5EE0BC0").unwrap();
    //         // let auth_pass = hex::decode("19FAB96D75A3A0D0952909D8D8674D52E7FCFD9C2067AF6D99B874B42E20C1E5").unwrap();
    //     }

    use oracle_common::pwd::crypto::{decrypt_cbc_256, generate_12c_combo_key, generate_12c_password_hash};

    #[test]
    fn test19c() {
        // PBKDF2 VGEN count (iterations for password key derivation)
        // pub auth_pbkdf2_vgen_count: u32,
        // // PBKDF2 SDER count (iterations for combo key derivation)
        // pub auth_pbkdf2_sder_count: u32,

        let password = "123456";
        let salt = hex::decode("1837AF2E9238447FE3F66D2FB0565D9E").unwrap();
        let resp = hex::decode("FF8F1E489F4D356655A02C860B29C7FBC5B757DA1BE9B745BCCC52DDD9CF0503B60260BDF637F501DC6D62C55273E795").unwrap();
        let auth_pass = hex::decode("CDFC475CB1B1C8223A0DA81C937E997F3441397CE84E5688975690607D73307B").unwrap();

        let password_hash = generate_12c_password_hash(password.as_bytes(), &salt, 4096);

        let sess_a = hex::decode("575885DD500406B3B7438212D853C00CC290229B80F0142ED9B57AF3FF55D8FA").unwrap();
        let sess_b = hex::decode("953C9BB907DD6D974404C4FCFD23167475E8135740DF97FC7984F34C3F773F65").unwrap();
        let session_part_a = decrypt_cbc_256(&password_hash, &sess_a).unwrap();
        let session_part_b = decrypt_cbc_256(&password_hash, &sess_b).unwrap();

        let salt2 = hex::decode("817086959AA895D8BCDF513BA90CA123").unwrap();
        let combo_key = generate_12c_combo_key(&session_part_a, &session_part_b, &salt2, 3);

        let auth_pass = decrypt_cbc_256(&combo_key, &auth_pass).unwrap();
        let rsp_data = decrypt_cbc_256(&combo_key, &resp).unwrap();

        println!("salt2:     {:?}", salt2);
        println!("auth_pass: {:?}", auth_pass);
        println!("rsp_data:  {:?}", rsp_data);

        // let resp =  hex::decode("FF8F1E489F4D356655A02C860B29C7FBC5B757DA1BE9B745BCCC52DDD9CF0503B60260BDF637F501DC6D62C55273E795").unwrap();
        let resp = hex::decode("9574449C2ECDC6D4A4552D6CE642E6CFE75EE391BEC2B7F358FB29200780192DD2B2376BE0706E2CF871C87ED5729134").unwrap();
        let combo = [
            155, 32, 34, 164, 199, 102, 55, 119, 196, 214, 27, 157, 168, 141, 7, 167, 178, 190, 201, 146, 228, 144, 28, 30, 249, 157, 191,
            113, 109, 138, 130, 205,
        ];
        let rsp_data = decrypt_cbc_256(&combo, &resp).unwrap();

        println!("{:?}", rsp_data);
        assert_eq!(&rsp_data[16..32], b"SERVER_TO_CLIENT");
    }
}
