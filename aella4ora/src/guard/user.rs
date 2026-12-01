use oracle_common::flags::AuthMode;


// 判断规格：
// 1，用户名为SYS
// 2，权限缺失 SYSDBA or SYSOPER
pub struct UserGuard {}

impl UserGuard {

    //
    pub fn do_guard(&self, auth_user: &str, auth_mode: AuthMode) -> bool {
        //
        if auth_user.eq_ignore_ascii_case("SYS") {
            auth_mode.contains(AuthMode::LOGON_SYSDBA) || auth_mode.contains(AuthMode::LOGON_SYSOPER)
        } else {
            true
        }
    }
}
