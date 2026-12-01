use std::borrow::Cow;

use anyhow::{Result, anyhow};
use bytes::{BufMut, BytesMut};
use mysql_async::binlog::{
    EventFlags, EventType,
    events::{BinlogEventFooter, RotateEvent},
};
use mysql_common::{binlog::BinlogFileHeader, proto::MySerialize};

use crate::{
    packets::EventTypeExt,
    rpl::events::{
        BinlogCheckpointEvent, BinlogEventHeader,
        gtid_event::{MaGtid, MaGtidEvent, MaGtidListEvent},
    },
};

// 生成一个假事件头
pub fn ma_fake_event_header(
    event_type: u8,
    server_id: u32,
    event_size: u32,
    log_pos: u32,
) -> BinlogEventHeader {
    BinlogEventHeader::new(
        0,
        event_type,
        server_id,
        event_size,
        log_pos,
        EventFlags::LOG_EVENT_ARTIFICIAL_F,
    )
}

pub fn ma_serialize_event<T: MySerialize>(
    header: BinlogEventHeader,
    event_body: T,
    checksum: bool,
) -> BytesMut {
    let mut data = BytesMut::new();

    let mut header_buf = Vec::new();
    header.serialize(&mut header_buf);

    data.extend_from_slice(&header_buf);
    let mut buf = Vec::new();
    event_body.serialize(&mut buf);
    data.extend_from_slice(&buf);

    if header.event_type_raw() == EventType::FORMAT_DESCRIPTION_EVENT as u8 {
        data.put_u8(if checksum { 1 } else { 0 });
    } else if !checksum {
        return data;
    }

    let mut hasher = crc32fast::Hasher::new();
    let mut crc_buf = Vec::new();
    crc_buf.extend_from_slice(&header_buf);
    crc_buf.extend_from_slice(&buf);
    hasher.update(&crc_buf);
    data.put_u32_le(hasher.finalize().to_le());

    data
}

pub fn ma_heartbeat_event_header(
    server_id: u32,
    position: u32,
    str_len: usize,
    checksum: bool,
) -> BinlogEventHeader {
    let event_size = BinlogEventHeader::LEN
        + str_len
        + if checksum {
            BinlogEventFooter::BINLOG_CHECKSUM_LEN
        } else {
            0
        };
    BinlogEventHeader::new(
        0,
        mysql_async::binlog::EventType::HEARTBEAT_EVENT as u8,
        server_id,
        event_size as u32,
        position,
        EventFlags::default(),
    )
}

#[derive(Debug, Clone, PartialEq, Default)]
pub enum RplStartEventWith {
    // 是否从当前的事件开始复制
    Current,
    // 是否从下个事件开始复制
    Next,
    // 不知道从哪个事件开始
    #[default]
    Unknown,
}

// 检查GTID是否符合
pub fn start_rpl_event_with_gtid(
    start_with: &mut RplStartEventWith,
    _server_id: u32,
    request_gtid: &MaGtid,
    gtid_ev: &MaGtidEvent<'_>,
) -> Result<()> {
    // GTID 0-1-225 trans       master_server_id:1
    // GTID 0-1-226 ddl         master_server_id:1
    // GTID 0-1-227 ddl         master_server_id:1
    // GTID 0-1235-228 trans    master_server_id:1235
    //
    if request_gtid.domain_id() == gtid_ev.domain_id() {
        if request_gtid.sequence_id() == 0 && gtid_ev.sequence_id() == 1 {
            // 比较特殊
            *start_with = RplStartEventWith::Current;
            return Ok(());
        } else if request_gtid.sequence_id() == gtid_ev.sequence_id() {
            *start_with = match start_with {
                RplStartEventWith::Unknown => RplStartEventWith::Next,
                _ => RplStartEventWith::Current,
            };
            return Ok(());
        } else if request_gtid.sequence_id() > gtid_ev.sequence_id() {
            *start_with = RplStartEventWith::Unknown;
            return Ok(());
        } else {
            match start_with {
                RplStartEventWith::Next | RplStartEventWith::Current => {
                    *start_with = RplStartEventWith::Current;
                    return Ok(());
                }
                _ => {}
            };
        }
    }

    Err(anyhow!(
        "Error: connecting slave requested to start from GTID {}, which is not in the master's binlog.",
        request_gtid.to_string()
    ))
}

// 判断是否需要切换到上一个文件查找
pub fn start_rpl_event_with_gtid_list(
    start_with: &mut RplStartEventWith,
    request_gtid: &MaGtid,
    gtid_list_ev: &MaGtidListEvent,
) -> Result<bool> {
    // gtid_list: [ 0-1-212 ]
    for gtid in gtid_list_ev.gtid_list() {
        if request_gtid.domain_id() == gtid.domain_id()
            && request_gtid.server_id() == gtid.server_id()
        {
            // 同一个节点的GTID
            // 在本文件里
            // 等于，则表示这个GTID为上一个文件的最后一个事务，可以从这个文件从头开始
            if request_gtid.sequence_id() == gtid.sequence_id() {
                *start_with = RplStartEventWith::Current;
            }
            return Ok(request_gtid.sequence_id() >= gtid.sequence_id());
        }
    }

    // Fake Gtid_List Event on mysql-bin.000001
    if gtid_list_ev.gtid_list().is_empty() {
        return Ok(true);
    }

    Err(anyhow!(
        "Error: connecting slave requested to start from GTID {}, which is not in the master's binlog.",
        request_gtid.to_string()
    ))
}

pub fn ma_fake_rotate_event<'a>(
    server_id: u32,
    filename: impl Into<Cow<'a, [u8]>>,
    checksum: bool,
    mut end_log_pos: u64,
) -> BytesMut {
    if end_log_pos == 0 {
        end_log_pos = BinlogFileHeader::LEN as u64;
    }
    // 不计算POS
    let pos_len = 8;
    let event = RotateEvent::new(end_log_pos, filename);
    let event_size = BinlogEventHeader::LEN
        + pos_len
        + event.name_raw().len()
        + if checksum {
            BinlogEventFooter::BINLOG_CHECKSUM_LEN
        } else {
            0
        };
    let header = ma_fake_event_header(
        EventType::ROTATE_EVENT as u8,
        server_id,
        event_size as u32,
        end_log_pos as u32,
    );
    ma_serialize_event(header, event, checksum)
}

#[allow(unused)]
pub fn ma_fake_gtid_list_event(
    server_id: u32,
    mut log_end_pos: u32,
    semi_sync: bool,
    checksum: bool,
) -> BytesMut {
    let count = 0;
    // 19 + 4 + FAKE_PADDING_LEN + 4 : CRC
    // 19 + 4 + FAKE_PADDING_LEN     : NO_CRC
    let mut event_size = (BinlogEventHeader::LEN
        + (4 + (4 + 4 + 8) * count)
        + if checksum {
            BinlogEventFooter::BINLOG_CHECKSUM_LEN
        } else {
            0
        }) as u32; // Content, Variable Size, is (4 + (4 + 4 + 8 ) * n_GTIDs) Bytes;
    if count == 0 {
        // 2bytes padding for => (4 + 4 + 8 ) * n_GTIDs
        event_size += 2;
    }
    log_end_pos += event_size;
    let header = ma_fake_event_header(
        EventTypeExt::GTID_LIST_EVENT as u8,
        server_id,
        event_size,
        log_end_pos,
    );

    let event = MaGtidListEvent::new(Vec::new());
    ma_serialize_event(header, event, checksum)
}

#[allow(unused)]
pub fn ma_gtid_list_event(
    server_id: u32,
    log_end_pos: &mut u32,
    gtid_list: Vec<MaGtid>,
    checksum: bool,
) -> BytesMut {
    let count = gtid_list.len();
    // 19 + 4 + FAKE_PADDING_LEN + 4 : CRC
    // 19 + 4 + FAKE_PADDING_LEN     : NO_CRC
    let mut event_size = (BinlogEventHeader::LEN
        + (4 + (4 + 4 + 8) * count)
        + if checksum {
            BinlogEventFooter::BINLOG_CHECKSUM_LEN
        } else {
            0
        }) as u32; // Content, Variable Size, is (4 + (4 + 4 + 8 ) * n_GTIDs) Bytes;
    if count == 0 {
        // 2bytes padding for => (4 + 4 + 8 ) * n_GTIDs
        event_size += 2;
    }
    *log_end_pos += event_size;
    let header = ma_fake_event_header(
        EventTypeExt::GTID_LIST_EVENT as u8,
        server_id,
        event_size,
        *log_end_pos,
    );

    let event = MaGtidListEvent::new(gtid_list);
    ma_serialize_event(header, event, checksum)
}

pub fn ma_gtid_list_event2(
    server_id: u32,
    log_end_pos: u32,
    gtid_list: Vec<MaGtid>,
    checksum: bool,
) -> BytesMut {
    let count = gtid_list.len();
    // 当count =0时：
    // event_size = 19 + 4 + FAKE_PADDING_LEN + 4 : CRC
    // event_size = 19 + 4 + FAKE_PADDING_LEN     : NO_CRC
    let mut event_size = (BinlogEventHeader::LEN
        + (4 + (4 + 4 + 8) * count)
        + if checksum {
            BinlogEventFooter::BINLOG_CHECKSUM_LEN
        } else {
            0
        }) as u32; // Content, Variable Size, is (4 + (4 + 4 + 8 ) * n_GTIDs) Bytes;
    if count == 0 {
        // 2bytes padding for => (4 + 4 + 8 ) * n_GTIDs
        event_size += 2;
    }
    let header = ma_fake_event_header(
        EventTypeExt::GTID_LIST_EVENT as u8,
        server_id,
        event_size,
        log_end_pos,
    );

    let event = MaGtidListEvent::new(gtid_list);
    println!("gtid_list:header: {:?}", header);
    println!("gtid_list: {:?}", event);
    ma_serialize_event(header, event, checksum)
}

#[allow(unused)]
pub fn ma_binlog_checkpoint_event<'a>(
    server_id: u32,
    filename: impl Into<Cow<'a, [u8]>>,
    log_end_pos: &mut u32,
    checksum: bool,
) -> BytesMut {
    // u32长度为4个字节
    let filename_length = 4;
    let event = BinlogCheckpointEvent::new(filename);
    let event_size = BinlogEventHeader::LEN + filename_length + event.len();
    *log_end_pos += event_size as u32;
    let header = ma_fake_event_header(
        EventTypeExt::BINLOG_CHECKPOINT_EVENT as u8,
        server_id,
        event_size as u32,
        *log_end_pos,
    );
    ma_serialize_event(header, event, checksum)
}

// 前奏事件
#[derive(Debug, Clone)]
pub enum MaPreludeEvent {
    FakeRotate(BytesMut),
    FormatDescription(BytesMut),
    GtidList(BytesMut),
    // FakeGtidList(BytesMut),
    BinlogCheckpoint(BytesMut),
}

#[allow(unused)]
#[cfg(test)]
mod tests {
    use std::{
        fs::File,
        io::{BufReader, Read},
    };

    use mysql_async::binlog::{
        EventType,
        events::{BinlogEventHeader, FormatDescriptionEvent},
    };
    use mysql_common::{io::ParseBuf, proto::MyDeserialize};

    use crate::{
        com::query::select_func::unix_timestamp,
        packets::EventTypeExt,
        rpl::{
            events::gtid_event::{MaGtid, MaGtidEvent, MaGtidListEvent},
            ma_dump::{
                RplStartEventWith, start_rpl_event_with_gtid, start_rpl_event_with_gtid_list,
            },
        },
    };

    #[test]
    fn test() {
        let mut start_with = RplStartEventWith::Unknown;
        let request_ma_gtid = MaGtid::try_from("0-1-3".to_owned()).unwrap();

        let ma_gtid_ev = MaGtidEvent::new(0, 1);
        start_rpl_event_with_gtid(&mut start_with, 1, &request_ma_gtid, &ma_gtid_ev).unwrap();
        println!("start_with: {:?}", start_with);

        let ma_gtid_ev = MaGtidEvent::new(0, 2);
        start_rpl_event_with_gtid(&mut start_with, 1, &request_ma_gtid, &ma_gtid_ev).unwrap();
        println!("start_with: {:?}", start_with);

        let ma_gtid_ev = MaGtidEvent::new(0, 3);
        start_rpl_event_with_gtid(&mut start_with, 1, &request_ma_gtid, &ma_gtid_ev).unwrap();
        println!("start_with: {:?}", start_with);

        let ma_gtid_ev = MaGtidEvent::new(0, 4);
        start_rpl_event_with_gtid(&mut start_with, 1, &request_ma_gtid, &ma_gtid_ev).unwrap();
        println!("start_with: {:?}", start_with);

        start_with = RplStartEventWith::Unknown;
        let ma_gtid_ev = MaGtidEvent::new(0, 5);
        start_rpl_event_with_gtid(&mut start_with, 1, &request_ma_gtid, &ma_gtid_ev).unwrap();
        println!("start_with: {:?}", start_with);
    }

    #[test]
    fn test2() {
        let request_ma_gtid = MaGtid::try_from("0-1-123".to_owned()).unwrap();
        // let gtid_list_ev = MaGtidListEvent::new(
        //     1,
        //     0,
        //     vec![
        //         MaGtid::try_from("0-1-120".to_owned()).unwrap(),
        //         MaGtid::try_from("0-1234-121".to_owned()).unwrap(),
        //     ],
        //     false,
        //     false,
        // );

        // 判断是否需要切换到上一个文件查找
        // println!(
        //     "result: {:?}",
        //     start_rpl_event_with_gtid_list(&request_ma_gtid, &gtid_list_ev).unwrap()
        // );
    }

    #[test]
    fn test_prelude_fde() {
        // 1, 不完整binlog文件
        let file = File::open("/Users/lbk/aella/data/mysql-bin/mysql-bin.000001").unwrap();
        let mut input = BufReader::new(file);
        let mut buf = [0u8; 4];
        input.read_exact(&mut buf).unwrap();

        // 事件头
        let mut header_buf = [0u8; 19];
        input.read_exact(&mut header_buf).unwrap();

        // FDE事件
        // let fde = FormatDescriptionEvent::new(mysql_async::binlog::BinlogVersion::Version4);
        let header = BinlogEventHeader::deserialize((), &mut ParseBuf(&header_buf)).unwrap();
        let event_size = header.event_size();
        let event_body_size = event_size - 19;
        //
        let mut data_buf = vec![0u8; event_body_size as usize];
        input.read_exact(&mut data_buf).unwrap();

        let next_pos = 4 + header_buf.len() + data_buf.len();
        // println!("next_pos:: {next_pos}");
        // println!("header_pos:: {}", header.log_pos());
        assert_eq!(next_pos, 256);
        assert_eq!(header.log_pos(), 0);
    }

    #[test]
    fn test_prelude_fde2() {
        // 2, 完整binlog文件
        let file = File::open("/Users/lbk/aella/ma_test_binlog/mysql-bin.000001").unwrap();
        let mut input = BufReader::new(file);
        let mut buf = [0u8; 4];
        input.read_exact(&mut buf).unwrap();

        // 事件头
        let mut header_buf = [0u8; 19];
        input.read_exact(&mut header_buf).unwrap();

        // FDE事件
        // let fde = FormatDescriptionEvent::new(mysql_async::binlog::BinlogVersion::Version4);
        let header = BinlogEventHeader::deserialize((), &mut ParseBuf(&header_buf)).unwrap();
        let event_size = header.event_size();
        let event_body_size = event_size - 19;
        //
        let mut data_buf = vec![0u8; event_body_size as usize];
        input.read_exact(&mut data_buf).unwrap();

        let next_pos = 4 + header_buf.len() + data_buf.len();
        // println!("next_pos:: {next_pos}");
        // println!("header_pos:: {}", header.log_pos());
        assert_eq!(next_pos, 256);
        assert_eq!(header.log_pos(), 256);
    }

    #[test]
    fn test_prelude_fde3() {
        // 2, 完整binlog文件
        let file = File::open("/Users/lbk/aella/ma_test_binlog/mysql-bin.000001").unwrap();
        let mut input = BufReader::new(file);
        let mut buf = [0u8; 4];
        input.read_exact(&mut buf).unwrap();

        let mut next_pos = 4;
        loop {
            // 事件头
            let mut header_buf = [0u8; 19];
            if let Err(e) = input.read_exact(&mut header_buf) {
                break;
            }

            // FDE事件
            // let fde = FormatDescriptionEvent::new(mysql_async::binlog::BinlogVersion::Version4);
            let header = BinlogEventHeader::deserialize((), &mut ParseBuf(&header_buf)).unwrap();
            let event_size = header.event_size();
            let event_body_size = event_size - 19;
            //
            let mut data_buf = vec![0u8; event_body_size as usize];
            input.read_exact(&mut data_buf).unwrap();

            next_pos += event_size;
            // println!("next_pos:: {next_pos}");
            // println!("header_pos:: {}", header.log_pos());
            if header.event_type_raw() == EventType::FORMAT_DESCRIPTION_EVENT as u8 {
                assert_eq!(header.log_pos(), next_pos);
            } else if header.event_type_raw() == EventType::GTID_EVENT as u8 {
                // 正式事件开始
                assert_eq!(next_pos, header.log_pos());
                break;
            }
        }
    }

    #[test]
    fn test_prelude_fde4() {
        // 1, 不完整binlog文件
        let file = File::open("/Users/lbk/aella/data/mysql-bin/mysql-bin.000001").unwrap();
        let mut input = BufReader::new(file);
        let mut buf = [0u8; 4];
        input.read_exact(&mut buf).unwrap();

        let mut next_pos = 4;
        let mut offset = 0;
        loop {
            // 事件头
            let mut header_buf = [0u8; 19];
            if let Err(e) = input.read_exact(&mut header_buf) {
                break;
            }

            // FDE事件
            // let fde = FormatDescriptionEvent::new(mysql_async::binlog::BinlogVersion::Version4);
            let header = BinlogEventHeader::deserialize((), &mut ParseBuf(&header_buf)).unwrap();
            let event_size = header.event_size();
            let event_body_size = event_size - 19;
            //
            let mut data_buf = vec![0u8; event_body_size as usize];
            input.read_exact(&mut data_buf).unwrap();

            next_pos += event_size;
            // println!("next_pos:: {next_pos}");
            // println!("header_pos:: {}", header.log_pos());
            if header.event_type_raw() == EventType::FORMAT_DESCRIPTION_EVENT as u8 {
                // assert_ne!(header.log_pos(), next_pos);
            } else if header.event_type_raw() == EventTypeExt::GTID_EVENT as u8 {
                // 正式事件开始
                offset = header.log_pos() - next_pos;
                assert_eq!(next_pos, header.log_pos());
                break;
            }
        }

        // let a = [66, 0, 0, 3, 0, 138, 193, 231, 104, 33, 211, 2, 150, 73, 65, 0, 0, 0, 219, 0, 0, 0, 0, 0, 1, 40, 171, 237, 255, 165, 25, 17, 240, 157, 6, 86, 69, 207, 57, 79, 251, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 59, 74, 245, 85];
    }
}
