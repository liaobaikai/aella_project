Event Header Structure, 19 Bytes
https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/2-binlog-event-header


uint<4> Timestamp (creation time).
uint<1> Event Type (type_code).
uint<4> Server_id (server which created the event).
uint<4> Event Length (header + data).
uint<4> Next Event position.
uint<2> Event flags.



Event flags:
0x0001       LOG_EVENT_BINLOG_IN_USE_F
0x0002       LOG_EVENT_FORCED_ROTATE_F (unused).
0x0004       LOG_EVENT_THREAD_SPECIFIC_F 
0x0008       LOG_EVENT_SUPPRESS_USE_F 
0x0010       LOG_EVENT_UPDATE_TABLE_MAP_VERSION_F  (unused).
0x0020       LOG_EVENT_ARTIFICIAL_F 
0x0040       LOG_EVENT_RELAY_LOG_F 
0x0080       LOG_EVENT_IGNORABLE_F 
0x0100       LOG_EVENT_NO_FILTER_F (no description yet).
0x0200       LOG_EVENT_MTS_ISOLATE_F (no description yet).
0x8000       LOG_EVENT_SKIP_REPLICATION_F 



https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/2-binlog-event-header#event-type

0x02    QUERY_EVENT
0x03    STOP_EVENT
0x04    ROTATE_EVENT
0x10    XID_EVENT
0x0d    RAND_EVENT
0x0e    USER_VAR_EVENT
0x0f    FORMAT_DESCRIPTION_EVENT
0x13    TABLE_MAP_EVENT
0x1b    HEARTBEAT_LOG_EVENT √
0xa0    ANNOTATE_ROWS_EVENT √
0xa1    BINLOG_CHECKPOINT_EVENT √
0xa2    GTID_EVENT    √
0xa3    GTID_LIST_EVENT √
0xa4    START_ENCRYPTION_EVENT  x
0xa5    QUERY_COMPRESSED_EVENT  x
0xa6    WRITE_ROWS_COMPRESSED_V1  x
0xa7    UPDATE_ROWS_COMPRESSED_V1  x
0xa8    DELETE_ROWS_COMPRESSED_V1  x
0xa9    WRITE_ROWS_V1  ~
0xaa    UPDATE_ROWS_V1 ~
0xab    DELETE_ROWS_V1 ~

0x0f -> 0xa3 -> 0xa1


Binlog Event Header:
https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_replication_binlog_event.html#sect_protocol_replication_binlog_event_sbr

semi_sync:
https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/4-semi-sync-replication



Binlog::EventHeader:
Type	Name	Description
int<4>	timestamp	seconds since unix epoch
int<1>	event_type	See mysql::binlog::event::Log_event_type
int<4>	server-id	server-id of the originating mysql-server. Used to filter out events in circular replication
int<4>	event-size	size of the event (header, post-header, body)
int<4>	log-pos	position of the next event
int<2>	flags	See Binlog Event Header Flags

Header Flags:
0x4     LOG_EVENT_THREAD_SPECIFIC_F 
0x8     LOG_EVENT_SUPPRESS_USE_F
0x20    LOG_EVENT_ARTIFICIAL_F
0x40    LOG_EVENT_RELAY_LOG_F 
0x80    LOG_EVENT_IGNORABLE_F
0x100   LOG_EVENT_NO_FILTER_F 
0x200   LOG_EVENT_MTS_ISOLATE_F 



注意点:
1) 作为源端时,需要和mysql/mariadb版本保持一致,否则会启动slave失败
2) Gtid仅作为启动的断点,启动复制后,后续会已file_pos为准.
原因:Gtid为事务级, File_Pos为事件级


生成证书

openssl genrsa -out server-key.pem 2048 
openssl req -new -key server-key.pem -out server-csr.pem -subj "/C=CN"
openssl genrsa -out ca-key.pem 2048
openssl req -new -x509 -nodes -days 365 -key ca-key.pem -out ca.pem -subj "/C=CN"
openssl x509 -req -in server-csr.pem -CA ca.pem -CAkey ca-key.pem -CAcreateserial -out server-cert.pem -days 365


[mysqld]
ssl-ca=ca.pem
ssl-cert=server-cert.pem
ssl-key=server-key.pem


# sm4加解密
select sm4_en_password('123456');
select sm4_de_password('zh1+fixB7JgPRpH8M2Vwow==');

select sm4_en_password('123456', key, iv);
select sm4_de_password('zh1+fixB7JgPRpH8M2Vwow==', key, iv);




lbk@LBKdeMacBook-Pro ~ % mysql -uroot -pX.h6w/5krT1v -P8082 --ssl-ca=/Users/lbk/aella/ssl/ca.pem 
ERROR 2026 (HY000): TLS/SSL error: Hostname verification failed


mysql -uroot -pX.h6w/5krT1v -P8082 --ssl-ca=/Users/lbk/aella/ssl/ca.pem -h127.0.0.1



当程序突然异常，这种情况，日志打印了Event 80 0x19 at mysql-bin.000002 101674240, behind 330s, up，但是master.info可能没有更新到最新
如下：
  ...
  "seconds_behind_master": 330,
  "gtid_slave_pos": "0-1-41",
  "source_server_id": 1,
  "current_gtid": "0-1-42",
  "current_gtid_event_sequence": 79
}
这种情况下，事件Event 80 0x19 at mysql-bin.000002 101674240, behind 330s, up会再次写到日志中。

09 11 22:47:45.449  INFO 6741667 aella::rpl::io_thread:527     : Semi-sync status off, db-time 2025-09-11 14:42:15
09 11 22:47:45.449  INFO 6741667 aella::rpl::io_thread:662     : Event 77 0x19 at mysql-bin.000002 101649610, behind 330s, up
09 11 22:47:45.450  INFO 6741662 aella::rpl::io_thread:527     : Semi-sync status off, db-time 2025-09-11 14:42:15
09 11 22:47:45.450  INFO 6741662 aella::rpl::io_thread:662     : Event 78 0x19 at mysql-bin.000002 101657820, behind 330s, up
09 11 22:47:45.451  INFO 6741666 aella::rpl::io_thread:527     : Semi-sync status off, db-time 2025-09-11 14:42:15
09 11 22:47:45.451  INFO 6741666 aella::rpl::io_thread:662     : Event 79 0x19 at mysql-bin.000002 101666030, behind 330s, up
09 11 22:47:45.451  INFO 6741667 aella::rpl::io_thread:527     : Semi-sync status off, db-time 2025-09-11 14:42:15
09 11 22:47:45.451  INFO 6741667 aella::rpl::io_thread:662     : Event 80 0x19 at mysql-bin.000002 101674240, behind 330s, up




Event 553 0x17 at mysql-bin.000002 28481128, behind 1697s, up


每次执行start slave后，mysql-relay-log会切换到下一个日志



支持特性：
1、通过mysql客户端登录
支持Caching_sha2_password\Sha256_password\Mysql_native_password算法
2、通过stop slave&start slave启动IO_thread，mariadb用法基本兼容
STOP SLAVE;
reset slave;
SET GLOBAL gtid_slave_pos='0-1-0';
CHANGE MASTER TO
MASTER_HOST='gzdsg.baikai.top',
MASTER_USER='root',
MASTER_PASSWORD='123456',
MASTER_PORT=4408,
MASTER_USE_GTID = slave_pos;
START SLAVE;
show slave status\G

3、支持show slave status查看slave状态
show slave status\G

4、支持指定版本，作为源端时，版本需和目标端保持一致
set global version='10.3.39';
5、不支持binlog超过4G的情况

6、【特别注意】解析slave的mysqld-relay-bin.000001日志和原生主库的binlog日志不一样，且大小不一致，原因是如下：
对于原生的Slave，执行start slave / start replica 后，会在Relay_Log_File日志中生成几个事件，我们会看到有如下的日志：
1）FORMAT_DESCRIPTION_EVENT（原生） -> ROTATE_EVENT -> FORMAT_DESCRIPTION_EVENT（From Aella）
2）FORMAT_DESCRIPTION_EVENT（原生） -> FORMAT_DESCRIPTION_EVENT（From Aella）
属于正常现象，在 show slave status / show replica status 中，我们主要关心  Master_Log_File & Read_Master_Log_Pos

7、在启动binlog_dump之前，发送前奏事件（告诉slave切日志）
MariaDB: 1) Fake ROTATE EVENT -> 2) FORMAT_DESCRIPTION_EVENT -> 3) Fake GTID_LIST EVENT -> 4) BINLOG_CHECKPOINT_EVENT -> 5) Gtid list


8、mysql: 如含有匿名事务，需要将GTID_MODE设置为 ON_PERMISSIVE，否则无法复制！（应制定规范将GTID_MODE设置为ON）

9、MySQL、Mariadb生成的binlog和主库的binlog md5sum可能会不一致，因为第22个字节，即FDE事件中的EventFlags可能含有 LOG_EVENT_BINLOG_IN_USE_F，但LOG_EVENT_BINLOG_IN_USE_F不参与CRC计算
查看第22字节：

通过binlogdump生成的binlog文件
lbk@LBKdeMacBook-Pro mysql-bin % od -A x -N 1 -j 21 1234567891_mysql-bin.000002
0000015    000000                                                        
0000016

主库的binlog文件
lbk@LBKdeMacBook-Pro mysql-bin % od -A x -N 1 -j 21 ~/Downloads/mysql-bin.000002  
0000015    000001                                                        
0000016

修改第22个字节
echo -n -e "\x43" | dd of=1234567891_mysql-bin.000002 bs=1 count=1 seek=21 conv=notrunc

验证md5一致：
lbk@LBKdeMacBook-Pro mysql-bin % md5sum 1234567891_mysql-bin.000002
c5328f9794c9ea1a9fea2b663b137020  1234567891_mysql-bin.000002
lbk@LBKdeMacBook-Pro mysql-bin % md5sum ~/Downloads/mysql-bin.000002
c5328f9794c9ea1a9fea2b663b137020  /Users/lbk/Downloads/mysql-bin.000002



511

od -A x -N 1 -j 577 mysql-bin.000003

od -A x -N 1 -j 577 mysql-bin.000003

echo -n -e "A" | dd of=mysql-bin.000005 bs=1 count=1 seek=577 conv=notrunc



计划实现：
1、首先分布式数据库直接读取DN节点日志，进行合并
2、目标库连接aella读取日志时，通过GTID区分channel
mysql: 
'channel1;dd9dac9c-b1b7-11f0-9433-ced4aa7bfc6d:10'
mariadb:
'channel1;0-2234567890-0'
3、Oracle支持

4、PG支持

5、防止启动多个相同channel的slave