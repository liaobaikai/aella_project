// use std::{
//     fs,
//     path::Path,
//     process::{Command, exit},
// };

// #[allow(unused)]
// struct SysInfo {
//     // 直接读取系统文件/etc/os-release中的 PRETTY_NAME
//     pretty_name: String,
//     // 发行名称
//     distribution_name: String,
//     // 发行版本：主版本，次版本，修订版本
//     version: (usize, Option<usize>, Option<usize>),
//     // 长期支持版本
//     lts: Option<String>,
// }

// fn parse_sys_version(s: Option<&str>) -> (usize, Option<usize>, Option<usize>) {
//     let mut major_version = 0;
//     let mut minor_version = None;
//     let mut patch_version = None;

//     if cfg!(target_os = "windows") {
//         // Windows版本获取
//     } else if cfg!(target_os = "macos") {
//         let version = execute_cmd("sw_vers", &["--ProductVersion"]).unwrap_or("0.0.0".to_owned());
//         for (index, s) in version.split(".").enumerate() {
//             match index {
//                 0 => major_version = s.parse::<usize>().unwrap_or_default(),
//                 1 => minor_version = Some(s.parse::<usize>().unwrap_or_default()),
//                 2 => patch_version = Some(s.parse::<usize>().unwrap_or_default()),
//                 _ => {}
//             }
//         }
//     } else if cfg!(all(unix)) {
//         //
//         for (index, s) in s.unwrap_or_default().split(".").enumerate() {
//             match index {
//                 0 => major_version = s.parse::<usize>().unwrap_or_default(),
//                 1 => minor_version = Some(s.parse::<usize>().unwrap_or_default()),
//                 2 => patch_version = Some(s.parse::<usize>().unwrap_or_default()),
//                 _ => {}
//             }
//         }
//     }

//     (major_version, minor_version, patch_version)
// }

// // 获取系统的商标/发行名称
// // Linux：
// // 1，如果文件/etc/os-release存在，优先读取这个文件里的NAME值
// // Windows：
// // MacOS：
// //
// fn parse_sys_info() -> SysInfo {
//     if cfg!(target_os = "windows") {
//         // Windows版本获取
//         return SysInfo {
//             pretty_name: "Windows".to_owned(),
//             distribution_name: "Windows".to_owned(),
//             version: (0, None, None),
//             lts: None,
//         };
//     } else if cfg!(target_os = "macos") {
//         let distribution_name =
//             execute_cmd("sw_vers", &["--productName"]).unwrap_or("macOS".to_owned());
//         let version = parse_sys_version(None);
//         return SysInfo {
//             pretty_name: format!(
//                 "{} {}{}{}",
//                 distribution_name,
//                 version.0,
//                 version
//                     .1
//                     .and_then(|s| format!(".{}", s).into())
//                     .unwrap_or_default(),
//                 version
//                     .2
//                     .and_then(|s| format!(".{}", s).into())
//                     .unwrap_or_default()
//             ),
//             distribution_name,
//             version,
//             lts: None,
//         };
//     } else if cfg!(all(unix)) {
//         // Alpine Linux, Ubuntu, Oracle Linux Server, openEuler
//         let path = Path::new("/etc/os-release");
//         // 文件存在
//         let mut distribution_name = String::new();
//         let mut version = (0, None, None);
//         let mut pretty_name = String::new();
//         if path.exists() {
//             // 读取文件
//             match fs::read_to_string("/etc/os-release") {
//                 Ok(s) => {
//                     for line in s.lines() {
//                         if line.starts_with("NAME=") && distribution_name.is_empty() {
//                             distribution_name.push_str(
//                                 line.replace("NAME=", "")
//                                     .trim_start_matches("\"")
//                                     .trim_end_matches("\""),
//                             );
//                         } else if line.starts_with("VERSION_ID=") && version.0 == 0 {
//                             version = parse_sys_version(Some(
//                                 line.replace("VERSION_ID=", "")
//                                     .trim_start_matches("\"")
//                                     .trim_end_matches("\""),
//                             ));
//                         } else if line.starts_with("PRETTY_NAME=") && pretty_name.is_empty() {
//                             pretty_name.push_str(
//                                 line.replace("PRETTY_NAME=", "")
//                                     .trim_start_matches("\"")
//                                     .trim_end_matches("\""),
//                             );
//                         }
//                     }
//                 }
//                 Err(e) => {
//                     eprintln!("read file /etc/os-release failed, {e}");
//                     exit(1);
//                 }
//             }
//         } else {
//             eprintln!("Unsupported OS");
//             exit(1)
//         }
//         return SysInfo {
//             pretty_name,
//             distribution_name,
//             version,
//             lts: None,
//         };
//     } else {
//         eprintln!("Unsupported OS");
//         exit(1)
//     }
// }

// fn execute_cmd(cmd: &str, args: &[&str]) -> Option<String> {
//     let output = Command::new(cmd).args(args).output().ok()?;
//     if !output.status.success() {
//         return None;
//     }
//     Some(String::from_utf8(output.stdout).ok()?.trim().to_string())
// }

fn main() {
    // Link with the C library that contains gr_create_inst function
    #[cfg(not(feature = "dev"))]
    println!("cargo:rustc-link-lib=dylib=grapi");
    // If the library is in a non-standard location, uncomment and modify the line below:
    #[cfg(not(feature = "dev"))]
    println!("cargo:rustc-link-search=native=/data/omm/lib");

//     let sys_info = parse_sys_info();
//     println!("cargo:rustc-env=OS_PRODUCT_NAME={}", sys_info.pretty_name,);
//     println!(
//         "cargo:rustc-env=OS_DISTRIBUTION_NAME={}",
//         sys_info.distribution_name,
//     );

//     let s = if cfg!(target_arch = "x86_64") {
//         format!(
//             "mod common {{
//     include!(\"../bindings/x86_64/{}.rs\");
// }}
// pub mod version {{
//     include!(\"../bindings/x86_64/{}_version.rs\");
// }}",
//             sys_info.distribution_name, sys_info.distribution_name
//         )
//     } else if cfg!(target_arch = "aarch64") {
//         format!(
//             "mod common {{
//     include!(\"../bindings/aarch64/{}.rs\");
// }}
// pub mod version {{
//     include!(\"../bindings/aarch64/{}_version.rs\");
// }}",
//             sys_info.distribution_name, sys_info.distribution_name
//         )
//     } else {
//         // 其他
//         format!(
//             "mod common {{
//     include!(\"../bindings/x86_64/openEuler.rs\");
// }}
// pub mod version {{
//     include!(\"../bindings/x86_64/version.rs\");
// }}"
//         )
//     };
}
