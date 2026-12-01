use std::borrow::Cow;

use anyhow::{Result, anyhow};
use bytes::BytesMut;
use mysql_async::binlog::{
    EventType,
    events::{BinlogEventFooter, GtidEvent, RotateEvent},
};
use mysql_common::{binlog::BinlogFileHeader, proto::MySerialize};

use crate::{
    packets::{GnoInterval, Sid},
    rpl::{
        events::BinlogEventHeader,
        ma_dump::{RplStartEventWith, ma_fake_event_header, ma_serialize_event},
    },
};

pub fn my_fake_event_header(
    event_type: u8,
    server_id: u32,
    event_size: u32,
    log_pos: u32,
) -> BinlogEventHeader {
    ma_fake_event_header(event_type, server_id, event_size, log_pos)
}

pub fn my_serialize_event<T: MySerialize>(
    header: BinlogEventHeader,
    event_body: T,
    checksum: bool,
) -> BytesMut {
    ma_serialize_event(header, event_body, checksum)
}

pub fn my_fake_rotate_event<'a>(
    server_id: u32,
    filename: impl Into<Cow<'a, [u8]>>,
    checksum: bool,
    mut log_end_pos: u64,
) -> BytesMut {
    if log_end_pos == 0 {
        log_end_pos = BinlogFileHeader::LEN as u64;
    }
    // 不计算POS
    let pos_len = 8;
    let event = RotateEvent::new(log_end_pos, filename);
    let event_size = BinlogEventHeader::LEN
        + pos_len
        + event.name_raw().len()
        + if checksum {
            BinlogEventFooter::BINLOG_CHECKSUM_LEN
        } else {
            0
        };
    let header = my_fake_event_header(
        EventType::ROTATE_EVENT as u8,
        server_id,
        event_size as u32,
        0,
    );
    my_serialize_event(header, event, checksum)
}

pub fn is_after_previous_gtid(
    previous_gtid_intervals: &[GnoInterval],
    gtid_executed_intervals: &[GnoInterval],
) -> Result<bool> {
    let mut cloned_gtid_executed_intervals = gtid_executed_intervals.to_vec();
    // 是否在有效范围内，
    // 即gtid_executed_intervals范围需要大于previous_gtid_intervals
    let mut is_after_previous_gtid = false;
    for previous_gtid_interval in previous_gtid_intervals {
        is_after_previous_gtid = false;
        'e: for (index, gtid_executed_interval) in cloned_gtid_executed_intervals.iter().enumerate()
        {
            if *gtid_executed_interval == *previous_gtid_interval {
                cloned_gtid_executed_intervals.remove(index);
                is_after_previous_gtid = true;
                break 'e;
            }
            // start必须相同
            if gtid_executed_interval.start() == previous_gtid_interval.start() {
                is_after_previous_gtid =
                    previous_gtid_interval.end() <= gtid_executed_interval.end();
            } else {
                return Err(anyhow!(
                    "Slave has more GTIDs than the master has, using the master's SERVER_UUID. "
                ));
            }
        }
    }

    if gtid_executed_intervals.is_empty() {
        is_after_previous_gtid = false;
    }

    Ok(is_after_previous_gtid)
}

// 检查GTID是否在指定范围内
pub fn start_rpl_event_with_gtid_executed(
    start_with: &mut RplStartEventWith,
    _server_id: u32,
    gtid_executeds: &[Sid<'_>],
    sid: [u8; GtidEvent::ENCODED_SID_LENGTH],
    gno: u64,
) -> Result<()> {
    // 从第一个事件开始复制
    if gtid_executeds.is_empty() {
        *start_with = RplStartEventWith::Current;
        return Ok(());
    }

    for gtid_executed in gtid_executeds {
        if gtid_executed.uuid() == sid {
            let gtid_executed_intervals = gtid_executed.intervals();
            // 是否在有效范围内，
            for gtid_executed_interval in gtid_executed_intervals.iter() {
                if gtid_executed_interval.end() - 1 == gno {
                    // 从这个开始复制
                    *start_with = RplStartEventWith::Next;
                } else if gtid_executed_interval.end() <= gno {
                    *start_with = RplStartEventWith::Current;
                }
            }
        }
    }
    Ok(())
}

// 合并GTID intervals
pub fn merge_gtid_executed_intervals(gtid_executed: &mut Vec<Sid<'_>>) {
    for gtid in gtid_executed {
        let mut gtid_executed_intervals = gtid.intervals().to_vec();

        // 先排序
        gtid_executed_intervals.sort_by_key(|g| g.start());
        let mut new_gtid_executed_intervals = vec![];
        let mut frist_gtid_executed_interval = gtid_executed_intervals.remove(0);
        // 合并
        for gtid_executed_interval in gtid_executed_intervals.iter() {
            if frist_gtid_executed_interval.end() == gtid_executed_interval.start() {
                frist_gtid_executed_interval = GnoInterval::new(
                    frist_gtid_executed_interval.start(),
                    gtid_executed_interval.end(),
                );
            } else {
                // 不合并
                new_gtid_executed_intervals.push(frist_gtid_executed_interval);
                frist_gtid_executed_interval = gtid_executed_interval.clone();
            }
        }
        new_gtid_executed_intervals.push(frist_gtid_executed_interval);
        gtid.with_intervals(new_gtid_executed_intervals);
    }
}

// 转GTID字符串
pub fn gtid_executed_to_strings(gtid_executed: &[Sid<'_>]) -> String {
    let sids: Vec<String> = gtid_executed.iter().map(|sid| sid.to_string()).collect();
    sids.join(", ")
}

// 前奏事件
#[derive(Debug, Clone)]
pub enum MyPreludeEvent {
    FakeRotate(BytesMut),
    FormatDescription(BytesMut),
    PreviousGtids(BytesMut),
}

#[cfg(test)]
mod tests {
    use bytes::BufMut;

    #[test]
    fn test() {
        let fde = [
            121, 193, 231, 104, 15, 211, 2, 150, 73, 119, 0, 0, 0, 123, 0, 0, 0, 0, 0, 4, 0, 53,
            46, 55, 46, 51, 52, 45, 108, 111, 103, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 121, 193, 231,
            104, 19, 56, 13, 0, 8, 0, 18, 0, 4, 4, 4, 4, 18, 0, 0, 95, 0, 4, 26, 8, 0, 0, 0, 8, 8,
            8, 2, 0, 0, 0, 10, 10, 10, 42, 42, 0, 18, 52, 0, 1,
        ];
        let checksum_buf: [u8; 4] = [160, 16, 169, 191];
        println!(
            "CRC32: 0x{:02x}{:02x}{:02x}{:02x}",
            checksum_buf[3], checksum_buf[2], checksum_buf[1], checksum_buf[0]
        );

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&fde);
        // let crc_value = hasher.finalize().to_le();
        // println!("{:?}", crc_value);

        let mut crc_value = Vec::new();
        crc_value.put_u32_le(hasher.finalize());
        // println!("{:?}", hasher.finalize().to_le() == checksum);
        println!(
            "CRC32: 0x{:02x}{:02x}{:02x}{:02x}",
            crc_value[3], crc_value[2], crc_value[1], crc_value[0]
        );
    }
}
