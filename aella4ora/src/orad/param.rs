use std::{
    collections::HashMap,
    env,
    fs::File,
    io::Read,
    path::{self, Path, PathBuf},
    process::exit,
    sync::LazyLock,
};

use anyhow::Result;
use chrono::{FixedOffset, format::StrftimeItems};
use chrono_tz::Tz;
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::{ABNORMAL_EXIT_CODE, error::Error, orad::global_locks::GLOBAL_SYSVARS};

const SUPPORTED_DB_UNIQ_NAMES: [&'static str; 10] = [
    "aella", "aella1", "aella2", "aella3", "aella4", "aella5", "aella6", "aella7", "aella8", "aella9",
];
const SUPPORTED_DB_UNIQ_DGIDS: [u32; 10] = [
    973382711, 695579728, 3175182379, 3057392586, 411205252, 1157782588, 2437498427, 2977679196, 3311744783, 3668120508,
];

/// "Z" / "Zulu"
static RE_ZULU: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\Az(?:ulu)?\z").unwrap());

/// 偏移量形状：可选 UTC/GMT/UT 前缀 + 可选符号 + 时分秒
static RE_OFFSET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?ix)
        \A
        (?:(?:utc|gmt|ut|uct)\s*)?
        (?P<sign>[+-])?
        (?:
            (?P<h1>[0-9]{1,2}) (?: : (?P<m>[0-9]{2}) (?: : (?P<s>[0-9]{2}) )? )?
          | (?P<h2>[0-9]{2}) (?P<m2>[0-9]{2}) (?P<s2>[0-9]{2})?
        )
        \z",
    )
    .unwrap()
});

pub fn init_global_sysvars(config: PathBuf) -> Result<()> {
    let data = match File::open(config) {
        Ok(mut f) => {
            let mut buf = String::new();
            f.read_to_string(&mut buf)?;
            buf
        }
        Err(e) => {
            return Err(e.into());
        }
    };

    let mut config: AellaConfig = toml::from_str(&data)?;
    let mut global_sys_vars = GLOBAL_SYSVARS.write();
    *global_sys_vars = config.clone();
    global_sys_vars.aella_mut().with_defaults(config.inst())?;
    for (ins, var) in global_sys_vars.inst_mut().iter_mut() {
        if let Some(v) = &var.dgid() {
            log::info!("option: id, value: {:?}, scope: INST, instance: {}, from: FILE", v, ins);
        } else {
            let default_dgid = if let Some(index) = SUPPORTED_DB_UNIQ_NAMES.iter().position(|s| s == &ins.to_lowercase().as_str()) {
                SUPPORTED_DB_UNIQ_DGIDS.get(index).cloned().unwrap_or_default()
            } else {
                0
            };

            log::info!(
                "option: id, value: {:?}, scope: INST, instance: {}, from: DEFAULT",
                default_dgid,
                ins
            );
        }

        if let Some(v) = &var.lsq {
            log::info!("option: lsq, value: {:?}, scope: INST, instance: {}, from: FILE", v, ins);
        } else {
            log::info!("option: hsq, value: {{}}, scope: INST, instance: {}, from: DEFAULT", ins);
        }

        if let Some(v) = &var.hsq {
            log::info!("option: hsq, value: {:?}, scope: INST, instance: {}, from: FILE", v, ins);
        } else {
            log::info!("option: hsq, value: {{}}, scope: INST, instance: {}, from: DEFAULT", ins);
        }

        if let Some(v) = &var.time_zone {
            log::info!("option: time_zone, value: {:?}, scope: INST, instance: {}, from: FILE", v, ins);
        } else {
            log::info!(
                "option: time_zone, value: {:?}, scope: INST, instance: {}, from: DEFAULT",
                "Asia/Shanghai",
                ins
            );
        }

        if let Some(v) = &var.datetime_format {
            log::info!(
                "option: datetime_format, value: {:?}, scope: INST, instance: {}, from: FILE",
                v,
                ins
            );
        } else {
            log::info!(
                "option: datetime_format, value: {:?}, scope: INST, instance: {}, from: DEFAULT",
                "%m/%d/%y %H:%M:%S",
                ins
            );
        }
    }

    if log::log_enabled!(log::Level::Debug) {
        log::debug!("option::inst: {:?}", global_sys_vars.inst());
    }

    Ok(())
}

#[derive(Deserialize, Serialize, Debug, Clone, Default)]
pub struct AellaConfig {
    aella: Variable,
    // gdbn: map
    inst: HashMap<String, InstVariable>,
}

impl AellaConfig {
    #[allow(dead_code)]
    pub fn aella(&self) -> &Variable {
        &self.aella
    }
    pub fn aella_mut(&mut self) -> &mut Variable {
        &mut self.aella
    }

    #[allow(dead_code)]
    pub fn inst_mut(&mut self) -> &mut HashMap<String, InstVariable> {
        &mut self.inst
    }
    pub fn inst(&mut self) -> &HashMap<String, InstVariable> {
        &self.inst
    }
}

#[derive(Deserialize, Serialize, Debug, Clone, Default)]
pub struct Variable {
    port: Option<u16>,
    //
    basedir: Option<String>,
    datadir: Option<String>,

    max_connections: Option<u32>,
    conn_buf_init_size: Option<u32>,
    net_read_timeout: Option<u32>,

    // default: "${basedir}/data"
    standby_archive_dest: Option<String>,
    // default: "%n_%t_%s_%r.arc"
    log_archive_format: Option<String>,
    // default: "aella"
    db_unique_name: Option<String>,
    /// 同时允许哪些数据库连过来
    /// 连接方式：
    ///    主库配置TNS需要配置db_unique_names里面其中的一个，如果不存在，则直接报错。
    /// 暂时最大支持10个主库连接过来。
    db_unique_names: Option<Vec<String>>,
    // 指定SYS用户的登录文件
    // 文件由orapwd生成
    remote_login_passwordfiles: Option<Vec<String>>,

    // IP限制，默认是%，全部放通
    ip_rule_limits: Option<Vec<String>>,
    //
    enable_checksum: Option<bool>,
    fixed_redo_header_on_switch: Option<bool>,
    readonly_on_close: Option<bool>,
}

impl Variable {
    pub fn port(&self) -> u16 {
        self.port.unwrap_or(9527)
    }

    #[allow(unused)]
    pub fn basedir(&self) -> String {
        let current_dir = env::current_dir().unwrap();
        let current_dir = current_dir.to_str().unwrap().to_string();
        self.basedir.clone().unwrap_or(current_dir)
    }

    pub fn datadir(&self) -> &String {
        self.datadir.as_ref().unwrap()
    }

    pub fn standby_archive_dest(&self, db_id: u32) -> String {
        let value = self.standby_archive_dest.clone().unwrap_or_default();
        if value.ends_with("%d") && db_id > 0 {
            value.replace("%d", &db_id.to_string())
        } else {
            value
        }
    }

    pub fn log_archive_format(&self) -> String {
        self.log_archive_format.clone().unwrap_or("%n_%t_%s_%r.arc".to_owned())
    }

    // pub fn db_unique_name(&self) -> String {
    //     self.db_unique_name.clone().unwrap_or("aella".to_owned())
    // }

    pub fn dgid(&self, db_unique_name: &str) -> u32 {
        if !self.check_service_name(&db_unique_name.to_string()) {
            return 0;
        }
        let Some(index) = SUPPORTED_DB_UNIQ_NAMES
            .iter()
            .position(|s| s == &db_unique_name.to_lowercase().as_str())
        else {
            return 0;
        };
        SUPPORTED_DB_UNIQ_DGIDS.get(index).cloned().unwrap_or_default()
    }

    pub fn db_unique_names(&self) -> &Option<Vec<String>> {
        &self.db_unique_names
    }

    pub fn check_service_name(&self, service_name: &String) -> bool {
        let Some(db_unique_names) = &self.db_unique_names else {
            return false;
        };
        db_unique_names.contains(service_name)
    }

    pub fn ip_rule_limits(&self) -> Vec<String> {
        self.ip_rule_limits.clone().unwrap()
    }

    pub fn conn_buf_init_size(&self) -> u32 {
        self.conn_buf_init_size.unwrap()
    }

    pub fn max_connections(&self) -> u32 {
        self.max_connections.unwrap()
    }

    pub fn net_read_timeout(&self) -> u32 {
        self.net_read_timeout.unwrap()
    }

    pub fn enable_checksum(&self) -> bool {
        self.enable_checksum.unwrap_or(false)
    }

    pub fn fixed_redo_header_on_switch(&self) -> bool {
        self.fixed_redo_header_on_switch.unwrap_or(true)
    }

    pub fn readonly_on_close(&self) -> bool {
        self.readonly_on_close.unwrap_or(true)
    }

    pub fn with_defaults(&mut self, instances: &HashMap<String, InstVariable>) -> Result<()> {
        if self.port.is_none() {
            self.port = Some(9527);
            log::info!("option: port, value: 9527, scope: GLOBAL, from: DEFAULT",);
        } else {
            log::info!("option: port, value: {}, scope: GLOBAL, from: FILE", self.port.unwrap());
        }

        // basedir
        let basedir = match env::var_os("basedir") {
            Some(basedir) => {
                log::info!("option: basedir, value: {:?}, scope: GLOBAL, from: ENV", basedir);
                basedir.to_string_lossy().to_string()
            }
            None => {
                let basedir = canonicalize(self.basedir.clone(), &env::current_dir().unwrap().to_string_lossy());
                if self.basedir.is_none() {
                    log::info!("option: basedir, value: {:?}, scope: GLOBAL, from: DEFAULT", basedir);
                } else {
                    log::info!("option: basedir, value: {:?}, scope: GLOBAL, from: FILE", basedir);
                }
                unsafe {
                    env::set_var("basedir", &basedir);
                }
                basedir.to_owned()
            }
        };

        self.basedir = Some(basedir);

        let datadir = match env::var_os("datadir") {
            Some(datadir) => {
                log::info!("option: datadir, value: {:?}, scope: GLOBAL, from: ENV", datadir);
                datadir.to_string_lossy().to_string()
            }
            None => {
                let datadir = canonicalize(self.datadir.clone(), "${basedir}/data");
                if self.datadir.is_none() {
                    log::info!("option: datadir, value: {:?}, scope: GLOBAL, from: DEFAULT", datadir);
                } else {
                    log::info!("option: datadir, value: {:?}, scope: GLOBAL, from: FILE", datadir);
                }
                unsafe {
                    env::set_var("datadir", &datadir);
                }
                datadir
            }
        };
        self.datadir = Some(datadir.clone());

        let standby_archive_dest = canonicalize(self.standby_archive_dest.clone(), "${basedir}/dbs/%d");
        if self.standby_archive_dest.is_none() {
            log::info!(
                "option: standby_archive_dest, value: {:?}, scope: GLOBAL, from: DEFAULT",
                standby_archive_dest
            );
        } else {
            log::info!(
                "option: standby_archive_dest, value: {:?}, scope: GLOBAL, from: FILE",
                standby_archive_dest
            );
        }

        self.standby_archive_dest = Some(standby_archive_dest);

        if self.log_archive_format.is_none() {
            self.log_archive_format = Some("%t_%s_%r.dbf".to_string());
            log::info!(
                "option: log_archive_format, value: {:?}, scope: GLOBAL, from: DEFAULT",
                "%d_%t_%s_%r.dbf"
            );
        } else {
            log::info!(
                "option: log_archive_format, value: {:?}, scope: GLOBAL, from: FILE",
                self.log_archive_format.as_deref().unwrap()
            );
        }

        //
        if self.db_unique_names.is_none() {
            if let Some(db_unique_name) = &self.db_unique_name {
                self.db_unique_names = Some(vec![db_unique_name.to_owned()]);
                log::info!(
                    "option: db_unique_names, value: [{:?}], scope: GLOBAL, from: <DEFAULT::db_unique_name>",
                    db_unique_name
                );
            } else {
                self.db_unique_names = Some(vec!["aella".to_owned()]);
                log::info!("option: db_unique_names, value: [{:?}], scope: GLOBAL, from: DEFAULT", "aella");
            }
        } else {
            log::info!(
                "option: db_unique_names, value: {:?}, scope: GLOBAL, from: FILE",
                self.db_unique_names.as_deref().unwrap()
            );
        }

        if let Some(names) = &self.db_unique_names {
            for name in names {
                if self.dgid(name) == 0 {
                    let skip_checked = if let Some(inst) = instances.get(name) {
                        inst.dgid().is_some()
                    } else {
                        false
                    };

                    if !skip_checked {
                        return Err(
                            Error::InvalidParameterValue("db_unique_names".to_owned(), format!("invalid service name {:?}", name)).into(),
                        );
                    }
                }
            }
        }

        // 验证文件是否存在
        if let Some(remote_login_passwordfiles) = &self.remote_login_passwordfiles {
            for remote_login_passwordfile in remote_login_passwordfiles {
                if !remote_login_passwordfile.trim().is_empty() {
                    let orapw = Path::new(&datadir).join(remote_login_passwordfile);
                    if !orapw.exists() {
                        return Err(Error::InvalidParameterValue(
                            "remote_login_passwordfiles".to_owned(),
                            format!("invalid orapw {:?} => {:?}", remote_login_passwordfile, orapw.display()),
                        )
                        .into());
                    }
                }
            }
        }

        // 如果未配置，则默认放通
        if self.ip_rule_limits.is_none() {
            self.ip_rule_limits = Some(vec!["%".to_string()]);
            log::info!("option: ip_rule_limits, value: [{:?}], scope: GLOBAL, from: DEFAULT", "%");
        } else {
            log::info!(
                "option: ip_rule_limits, value: {:?}, scope: GLOBAL, from: FILE",
                self.ip_rule_limits.as_deref().unwrap()
            );
        }

        if self.max_connections.is_none() {
            self.max_connections = Some(151);
            log::info!("option: max_connections, value: 151, scope: GLOBAL, from: DEFAULT",);
        } else if self.max_connections < Some(1) || self.max_connections > Some(100000) {
            return Err(
                Error::InvalidParameterValue("max_connections".to_owned(), format!("must be from among alternate: 1 to 100000",)).into(),
            );
        } else {
            log::info!(
                "option: max_connections, value: {}, scope: GLOBAL, from: FILE",
                self.max_connections.unwrap()
            );
        }

        if self.conn_buf_init_size.is_none() {
            self.conn_buf_init_size = Some(1048576);
            log::info!("option: conn_buf_init_size, value: 1048576, scope: GLOBAL, from: DEFAULT",);
        } else if self.conn_buf_init_size < Some(1024) || self.conn_buf_init_size > Some(2_000_000_000u32) {
            return Err(Error::InvalidParameterValue(
                "conn_buf_init_size".to_owned(),
                format!("must be from among alternate: 1024 to 2000000000",),
            )
            .into());
        } else {
            log::info!(
                "option: conn_buf_init_size, value: {}, scope: GLOBAL, from: FILE",
                self.conn_buf_init_size.unwrap()
            );
        }

        if self.net_read_timeout.is_none() {
            self.net_read_timeout = Some(1800);
            log::info!("option: net_read_timeout, value: 1800, scope: GLOBAL, from: DEFAULT",);
        } else if self.net_read_timeout < Some(1) || self.net_read_timeout > Some(31536000u32) {
            return Err(Error::InvalidParameterValue(
                "net_read_timeout".to_owned(),
                format!("must be from among alternate: 1 to 31536000",),
            )
            .into());
        } else {
            log::info!(
                "option: net_read_timeout, value: {}, scope: GLOBAL, from: FILE",
                self.net_read_timeout.unwrap()
            );
        }

        if let Some(enable_checksum) = self.enable_checksum {
            log::info!("option: enable_checksum, value: {}, scope: GLOBAL, from: FILE", enable_checksum);
        } else {
            self.enable_checksum = Some(false);
            log::info!("option: enable_checksum, value: false, scope: GLOBAL, from: DEFAULT");
        }

        if let Some(fixed_redo_header_on_switch) = self.fixed_redo_header_on_switch {
            log::info!(
                "option: fixed_redo_header_on_switch, value: {}, scope: GLOBAL, from: FILE",
                fixed_redo_header_on_switch
            );
        } else {
            self.fixed_redo_header_on_switch = Some(true);
            log::info!("option: fixed_redo_header_on_switch, value: false, scope: GLOBAL, from: DEFAULT");
        }

        if let Some(readonly_on_close) = self.readonly_on_close {
            log::info!("option: readonly_on_close, value: {}, scope: GLOBAL, from: FILE", readonly_on_close);
        } else {
            self.readonly_on_close = Some(true);
            log::info!("option: readonly_on_close, value: false, scope: GLOBAL, from: DEFAULT");
        }

        Ok(())
    }
}

#[derive(Deserialize, Serialize, Debug, Clone, Default)]
pub struct InstVariable {
    /// Low Sequence
    lsq: Option<HashMap<String, u32>>,
    /// High Sequence
    hsq: Option<HashMap<String, u32>>,
    // Timezone
    time_zone: Option<String>,
    datetime_format: Option<String>,
    //
    enable_checksum: Option<bool>,
    fixed_redo_header_on_switch: Option<bool>,
    //
    id: Option<u32>,
}

#[derive(Debug, Clone, Copy)]
pub enum TimeZoneSpec {
    Named(Tz),
    Fixed(FixedOffset),
}

impl Default for TimeZoneSpec {
    fn default() -> Self {
        TimeZoneSpec::Named(Tz::Asia__Shanghai)
    }
}

impl InstVariable {
    pub fn dgid(&self) -> Option<u32> {
        self.id
    }

    pub fn lsq_with_thrd(&self, thrd: u16) -> u32 {
        match &self.lsq {
            Some(map) => map.get(&format!("thrd{}", thrd)).cloned().unwrap_or_default(),
            None => 0,
        }
    }

    pub fn lsq_with_thrd2(&self, thrd: u16) -> Option<u32> {
        self.lsq.as_ref().and_then(|map| map.get(&format!("thrd{}", thrd)).cloned())
    }

    pub fn hsq_with_thrd(&self, thrd: u16) -> u32 {
        match &self.hsq {
            Some(map) => map.get(&format!("thrd{}", thrd)).cloned().unwrap_or_default(),
            None => 0,
        }
    }

    pub fn hsq_with_thrd2(&self, thrd: u16) -> Option<u32> {
        self.hsq.as_ref().and_then(|map| map.get(&format!("thrd{}", thrd)).cloned())
    }

    pub fn datetime_format(&self) -> Option<String> {
        if let Some(datetime_format) = &self.datetime_format {
            if let Err(e) = StrftimeItems::new(datetime_format).parse() {
                log::error!("datetime_format parse failed, {}, reset to defaults", e);
                None
            } else {
                Some(datetime_format.clone())
            }
        } else {
            None
        }
    }

    pub fn time_zone(&self) -> Result<TimeZoneSpec> {
        if let Some(s) = &self.time_zone {
            // ().map_err(|_| Error::InvalidTimezone(s.to_string()))?
            // "Asia/Shanghai"
            let Ok(tz) = s.parse::<Tz>() else {
                if RE_ZULU.is_match(s) {
                    return Ok(TimeZoneSpec::Named(Tz::Zulu));
                }
                if let Some(caps) = RE_OFFSET.captures(s) {
                    let unsigned = caps.name("sign").is_none();
                    let sign = if caps.name("sign").map(|m| m.as_str()) == Some("-") {
                        -1
                    } else {
                        1
                    };

                    let num = |names: [&str; 2]| -> i32 {
                        names
                            .iter()
                            .find_map(|n| caps.name(n))
                            .map(|m| m.as_str().parse().unwrap())
                            .unwrap_or(0)
                    };
                    let hh = num(["h1", "h2"]);
                    let mm = num(["m", "m2"]);
                    let ss = num(["s", "s2"]);

                    if hh > 23 || mm > 59 || ss > 59 {
                        return Err(Error::InvalidTimezone(s.to_string()).into());
                    }
                    if unsigned && (hh, mm, ss) != (0, 0, 0) {
                        return Err(Error::InvalidTimezone(s.to_string()).into());
                    }

                    let offset =
                        FixedOffset::east_opt(sign * (hh * 3600 + mm * 60 + ss)).ok_or_else(|| Error::InvalidTimezone(s.to_string()))?;

                    return Ok(TimeZoneSpec::Fixed(offset));
                }

                return Err(Error::InvalidTimezone(s.to_string()).into());
            };
            return Ok(TimeZoneSpec::Named(tz));
        }

        Ok(TimeZoneSpec::default())
    }
}

pub fn sysvars() -> Variable {
    let global_sys_vars = GLOBAL_SYSVARS.read();
    global_sys_vars.aella.clone()
}

pub fn sys_inst_vars(gdbn: &str) -> Option<InstVariable> {
    let global_sys_vars = GLOBAL_SYSVARS.read();
    global_sys_vars.inst.get(gdbn).cloned()
}

fn canonicalize(dir: Option<String>, default_path: &str) -> String {
    let value = match &dir {
        Some(value) => value,
        None => default_path,
    };

    let value = if cfg!(windows) {
        value.replace("/", "\\")
    } else {
        value.to_owned()
    };

    let value = match shellexpand::full(&value) {
        Ok(path) => path.to_string(),
        Err(e) => {
            log::error!("dir canonicalize {} expand failed, {:?}", value, e);
            exit(ABNORMAL_EXIT_CODE);
        }
    };

    let new_path = Path::new(&value.clone()).to_path_buf();
    match path::absolute(&new_path) {
        Ok(p) => p.display().to_string(),
        Err(e) => {
            log::error!("dir absolute {} failed, {:?}", new_path.display(), e);
            exit(ABNORMAL_EXIT_CODE);
        }
    }
}
