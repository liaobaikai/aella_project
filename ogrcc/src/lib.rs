pub mod grapi;
pub mod io;

#[cfg(test)]
mod tests {
    use crate::io::{EventReader, reader::HWoGREventReader};

    #[tokio::test]
    async fn test_reader() -> Result<(), anyhow::Error> {
        log4rs::init_file("log4rs.toml", Default::default()).unwrap();

        let mut reader =
            HWoGREventReader::new("./log", "127.0.0.1", "9527", "aella.index", "", "client", true, true, 60, 30, 10)
                .await?;

        println!(
            "1--last: {:?}, current: {:?}",
            reader.last_file().await?,
            reader.current_filename
        );

        println!(
            "1--find_file: {:?}, current: {:?}",
            reader.find_file("mysql-bin.000001").await?,
            reader.current_filename
        );

        println!(
            "2--previous_file: {:?}, current: {:?}",
            reader.previous_file().await?,
            reader.current_filename
        );

        println!(
            "3--next_file: {:?}, current: {:?}",
            reader.next_file().await?,
            reader.current_filename
        );

        println!(
            "4--previous_file: {:?}, current: {:?}",
            reader.previous_file().await?,
            reader.current_filename
        );

        println!(
            "5--next_file: {:?}, current: {:?}",
            reader.next_file().await?,
            reader.current_filename
        );

        println!(
            "6--next_file: {:?}, current: {:?}",
            reader.next_file().await?,
            reader.current_filename
        );

        println!(
            "7--next_file: {:?}, current: {:?}",
            reader.next_file().await?,
            reader.current_filename
        );

        println!(
            "8--next_file: {:?}, current: {:?}",
            reader.next_file().await?,
            reader.current_filename
        );

        println!(
            "9--next_file: {:?}, current: {:?}",
            reader.next_file().await?,
            reader.current_filename
        );

        Ok(())
    }


    #[tokio::test]
    async fn test_read_file() -> Result<(), anyhow::Error> {
        // 测试日志读取性能

        log4rs::init_file("log4rs.toml", Default::default()).unwrap();

        let mut reader =
            HWoGREventReader::new("./log", "127.0.0.1", "9527", "aella.index", "", "client", true, true, 60, 30, 10)
                .await?;

        println!(
            "1--find_file: {:?}, current: {:?}",
            reader.find_file("mysql-bin.000001").await?,
            reader.current_filename
        );

        reader.next_file().await?;


        if let Some(inner_async_file) = reader.reader_mut() {
            loop {
                let mut buf = vec![0u8; 8192];
                let size = inner_async_file.read_exact(&mut buf).await? as usize;
                if size < 1024 {
                    log::trace!("data: {:?}", size);
                    break;
                }
            }

        }

        if let Some(reader) = &mut reader.reader_mut() {
            log::trace!("read end... io_wait: {}", reader.read_io_wait().await?);
        }
        

        Ok(())
    }

}
