use std::{io, net::SocketAddr, str::FromStr};

use ipnetwork::IpNetwork;

use crate::{debug, err, info};

pub struct IpGuard {
    // 常见写法：
    // 192.168.0.0/24: 192.168.0.0 ~ 192.168.0.255
    // 192.168.0.0/16: 192.168.0.0 ~ 192.168.255.255
    rules: Vec<String>,
}

impl IpGuard {
    pub fn new(rules: Vec<String>) -> Self {
        Self { rules }
    }

    pub fn do_guard(&self, sid: u32, client: &SocketAddr) -> io::Result<bool> {
        let mut valid_addr = false;
        let client_ip = client.ip();
        let client_port = client.port();

        for rule in &self.rules {
            if rule.is_empty() {
                continue;
            }
            // 是否匹配
            valid_addr |= match IpNetwork::from_str(&rule) {
                Ok(net) => {
                    // 包含，放通
                    // 未指定，则全部 IP 放通
                    // 双方都是回环地址，则放通
                    let mut is_unspecified =
                        client_ip.is_ipv4() & net.is_ipv4() & net.network().is_unspecified();
                    is_unspecified |=
                        client_ip.is_ipv6() & net.is_ipv6() & net.network().is_unspecified();

                    let mut is_loopback =
                        client_ip.is_ipv4() & net.is_ipv4() & net.network().is_loopback();
                    is_loopback |=
                        client_ip.is_ipv6() & net.is_ipv6() & net.network().is_loopback();

                    debug!(
                        sid,
                        "[{}] - [{}] - hba_ident: Unspecified: {}, Address Contains IP: {}, Address & IP is Loopback: {}",
                        client_ip,
                        net,
                        is_unspecified,
                        net.contains(client_ip),
                        is_loopback,
                    );

                    is_unspecified | net.contains(client_ip) | is_loopback
                }
                Err(e) => {
                    if rule.trim() == "%" {
                        valid_addr |= true;
                        break;
                    }
                    err!(sid, "{:?} - invalid ip address, cause: {}", client_ip, e);
                    break;
                }
            };

            if valid_addr {
                break;
            }
        }

        if valid_addr {
            info!(sid, "{} - port {} - Allow", client_ip, client_port);
        } else {
            err!(
                sid,
                "{} - port {} - Forbidden, Not in IP-Rules",
                client_ip,
                client_port
            );
        }

        Ok(valid_addr)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::{IpAddr, Ipv4Addr, Ipv6Addr},
        str::FromStr,
    };

    use ipnetwork::IpNetwork;

    #[test]
    fn test() {
        let client_ip = "192.168.20.17";
        // 常见写法：
        // 192.168.0.0/24: 192.168.0.0 ~ 192.168.0.255
        // 192.168.0.0/16: 192.168.0.0 ~ 192.168.255.255
        let ip_guards = ["0.0.0.0", "192.168.0.0/24"].to_vec();

        let ip: IpAddr = match Ipv4Addr::from_str(&client_ip) {
            Ok(ip) => IpAddr::V4(ip),
            Err(_) => match Ipv6Addr::from_str(&client_ip) {
                Ok(ipv6) => IpAddr::V6(ipv6),
                Err(_) => {
                    log::error!("- - - Invalid client address: {}", &client_ip);
                    return;
                }
            },
        };

        let mut valid_addr = false;
        for ip_guard in ip_guards {
            if ip_guard.is_empty() {
                continue;
            }
            // 是否匹配
            valid_addr |= match IpNetwork::from_str(&ip_guard) {
                Ok(net) => {
                    // 包含，放通
                    // 未指定，则全部 IP 放通
                    // 双方都是回环地址，则放通
                    let mut is_unspecified =
                        ip.is_ipv4() & net.is_ipv4() & net.network().is_unspecified();
                    is_unspecified |= ip.is_ipv6() & net.is_ipv6() & net.network().is_unspecified();

                    let mut is_loopback =
                        ip.is_ipv4() & net.is_ipv4() & net.network().is_loopback();
                    is_loopback |= ip.is_ipv6() & net.is_ipv6() & net.network().is_loopback();

                    log::debug!(
                        "[{}] - [{}] - hba_ident: Unspecified: {}, Address Contains IP: {}, Address & IP is Loopback: {}",
                        ip,
                        net,
                        is_unspecified,
                        net.contains(ip),
                        is_loopback,
                    );

                    is_unspecified | net.contains(ip) | is_loopback
                }
                Err(e) => {
                    log::error!("[{}] - - invalid hba_ident.homl address, cause: {}", ip, e);
                    break;
                }
            };

            if valid_addr {
                break;
            }
        }

        println!("valid_addr: {}", valid_addr);
    }
}
