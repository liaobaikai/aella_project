
## ***Aella Server***
通过Rust语言自主研发的MySQL/MariaDB数据库模拟器，主要用于日志拉取（Slave）和日志发送（Master），且支持原生复制相关功能

### 软件设计思路(MySQL同MariaDB)

***For Master***
```mermaid
sequenceDiagram
  participant c as Client
  participant a as MariaDB Server
  participant s as Aella Server
  c ->> a: New connection
  a ->> c: Success
  c ->> a: COM(Change master to)
  a ->> c: Success
  c ->> a: COM(start slave)
  a ->> s: New connection
  a ->> s: COM_REGISTER_SLAVE
  a ->> s: COM_BINLOG_DUMP
  s ->> a: Binlog Network Stream
  a ->> a: Checksum, write relaylog and index
  a ->> s: Reply ack(when semi_sync is on)
  s ->> a: Binlog Event
  a ->> a: Checksum, write relaylog and index
```

***For Slave***
```mermaid
sequenceDiagram
  participant c as Client
  participant a as Aella Server
  participant s as MariaDB Server
  c ->> a: New connection
  a ->> c: Success
  c ->> a: COM(Change master to)
  a ->> c: Success
  c ->> a: COM(start slave)
  a ->> s: New connection
  a ->> s: COM_REGISTER_SLAVE
  a ->> s: COM_BINLOG_DUMP
  s ->> a: Binlog Network Stream
  a ->> a: Checksum, write binlog and index
  a ->> s: Reply ack(when semi_sync is on)
  s ->> a: Binlog Event
  a ->> a: Checksum, write binlog and index
```


***For Slave & For Master***
```mermaid
sequenceDiagram
  participant c as Client
  participant s as MariaDB Server(Standby)
  participant a as Aella Server
  participant p as MariaDB Server(Primary)
  c ->> a: New connection
  a ->> c: Success
  c ->> a: COM(Change master to)
  a ->> c: Success
  c ->> a: COM(start slave)
  a ->> p: New connection
  a ->> p: COM_REGISTER_SLAVE
  a ->> p: COM_BINLOG_DUMP
  p ->> a: Binlog Network Stream
  a ->> a: Checksum, write binlog and index
  a ->> p: Reply ack(when semi_sync is on)
  p ->> a: Binlog Event
  a ->> a: Checksum, write binlog and index
  s ->> a: New connection
  a ->> s: Success
  s ->> a: COM_REGISTER_SLAVE
  s ->> a: COM_BINLOG_DUMP
  a ->> s: Binlog Network Stream
  s ->> s: Checksum, write binlog and index
  s ->> a: Reply ack(when semi_sync is on)
  a ->> s: Binlog Event
  s ->> s: Checksum, write binlog and index
```



### 1. 原生半同步复制和异步复制功能支持情况
| Master/Source | Slave/Replica | Semi-Synchronous Replication | Traditional Replication | Compression Events |
|---------------|---------------|:---------------------------:|:-----------:|:----:|
| MySQL | Aella Server | √ | √ | √  ` 8.0.20+ ` |
| Aella Server | MySQL | √ | √ | √  ` 8.0.20+ ` |
| MariaDB | Aella Server | √ | √ | √  ` 10.3.0+ ` |
| Aella Server | MariaDB | √ | √ | √  ` 10.3.0+ ` |


### 2. 数据库版本兼容性
***2.1 MySQL Compatibility***
| Source_Version  | Master/Source | Slave/Replica | GTID | FILE_POS | Representative Version | Semi-Synchronous Replication | Traditional Replication |
|-----------------|:-----:|:------:|:----:|:--------:|:---------:|:-----------------:|:-----------:|
| 5.5.0+  | √ | √ | x | √ | `5.5.0` `5.5.8` `5.5.62` | √ | √ |
| 5.6.2+  | √ | √ | √ | √ | `5.6.51` | √ | √ |
| 5.7.1+  | √ | √ | √ | √ | `5.7.34` | √ | √ |
| 8.0.11+  | √ | √ | √ | √ | `8.0.39` | √ | √ |
| 8.1+  | √ | √ | √ | √ | `8.1.0` | √ | √ |
| 9.0+  | √ | √ | √ | √ | `9.4.0` | √ | √ |

***2.2 MariaDB Compatibility***
| Source_Version  | Master/Source | Slave/Replica | GTID | FILE_POS | Representative Version | Semi-Synchronous Replication | Traditional Replication |
|-----------------|:-----:|:------:|:----:|:--------:|:---------:|:-----------------:|:-----------:|
| 10.3.0+  | √ | √ | √ | √ | `10.3.0` `10.3.39` | √ | √ |
| 11  | √ | √ | √ | √ | `11.8.3` | √ | √ |
| 12  | √ | √ | √ | √ | `12.0.2` | √ | √ |

### 3. 认证插件支持情况

| Authentication Plugin | MySQL | MariaDB |
|-----------------------|:-----:|:-------:|
|mysql_old_password   | √ | √|
|mysql_native_password| √ |√ |
|caching_sha2_password| √ 8.0+|x |
|sha256_password      | √ |√ |



### 3. 使用方法

#### 软件参数配置

Aella 的配置文件是 aella.toml

```

[aella]
# Show All Variables: `show variables`
#-----------------------------------------------------------------------------
# Name          : port
# Datatype      : Integer
# Scope         : Global
# Dynamic       : No
# Description   : server port
# Valid values  : 1000 to 65535
# Default value : 9527
# Mandatory     : No
#-----------------------------------------------------------------------------
port = 9527

#-----------------------------------------------------------------------------
# Name          : version
# Datatype      : String
# Scope         : Global
# Dynamic       : Yes
# Description   : Aella Server toast version
# Valid values  : MySQL 5.5.0 ~ 9.4.0 and MariaDB 10.0.1 ~ 12.0.2
# Default value : None
# Mandatory     : Yes
#-----------------------------------------------------------------------------
version = "10.0.0"

#-----------------------------------------------------------------------------
# Name          : version_comment
# Datatype      : String
# Scope         : Global
# Dynamic       : Yes
# Description   : Aella Server toast version comment
# Default value : "Aella Server"
# Mandatory     : No
#-----------------------------------------------------------------------------
# version_comment = "Aella Server"

#-----------------------------------------------------------------------------
# Name          : protocol_version
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : MySQL or MariaDB binlog protocol version
# Default value : 10
# Mandatory     : Yes
#-----------------------------------------------------------------------------
# protocol_version = 10

#-----------------------------------------------------------------------------
# Name          : server_id
# Datatype      : Integer
# Scope         : Global
# Dynamic       : Yes
# Description   : Specify the number of server to be created
# Valid values  : 2 to 4,294,967,295
# Default value : 9527
# Mandatory     : No
#-----------------------------------------------------------------------------
server_id = 9527

#-----------------------------------------------------------------------------
# Name          : server_uuid
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : Specify the uuid of server to be created
# Valid values  : UUID
# Default value : Auto
# Mandatory     : No
#-----------------------------------------------------------------------------
# server_uuid = "ce73c6de-01f9-47ea-b7b8-70893beb73bc"

#-----------------------------------------------------------------------------
# Name          : binlog_checksum
# Datatype      : String
# Scope         : Global
# Dynamic       : Yes
# Description   : Write a checksum for each event in the binary log
# Valid values  : "CRC32", "None"
# Default value : "CRC32"
# Mandatory     : No
#-----------------------------------------------------------------------------
# binlog_checksum = "CRC32"

#-----------------------------------------------------------------------------
# Name          : max_allowed_packet
# Datatype      : Integer
# Scope         : Global, Session
# Dynamic       : Yes
# Description   : Limits of network packet size
# Default value : 67108864
# Minimum Value : 1024
# Maximum Value : 1073741824
# Mandatory     : No
#-----------------------------------------------------------------------------
# max_allowed_packet = 67108864

#-----------------------------------------------------------------------------
# Name          : rpl_semi_sync_master_enabled
# Datatype      : Boolean
# Scope         : Global
# Dynamic       : Yes
# Description   : Set up semisynchronous replication, Deprecated synonym for rpl_semi_sync_source_enabled.
# Valid values  : 0, 1
# Default value : 0
# Mandatory     : No
#-----------------------------------------------------------------------------
# rpl_semi_sync_master_enabled = 1

#-----------------------------------------------------------------------------
# Name          : rpl_semi_sync_source_enabled
# Datatype      : Boolean
# Scope         : Global
# Dynamic       : Yes
# Description   : Set up semisynchronous replication
# Valid values  : 0, 1
# Default value : 0
# Mandatory     : No
#-----------------------------------------------------------------------------
rpl_semi_sync_source_enabled = 1

#-----------------------------------------------------------------------------
# Name          : default_authentication_plugin
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : Authentication plugins, Automatic fallback when the client is unsupported, 
#                 Fallback order: caching_sha2_password -> sha2_password -> mysql_native_password
# Valid values  : "caching_sha2_password", "sha2_password", "mysql_native_password"
# Default value : "caching_sha2_password"
# Mandatory     : No
#-----------------------------------------------------------------------------
default_authentication_plugin = "caching_sha2_password"

#-----------------------------------------------------------------------------
# Name          : basedir
# Datatype      : File name
# Scope         : Global
# Dynamic       : No
# Description   : The path to the Aella Server installation base directory.
# Default value : None
# Mandatory     : No
#-----------------------------------------------------------------------------
basedir = "./"

#-----------------------------------------------------------------------------
# Name          : datadir
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : The path to the Aella server data directory
# Default value : ${basedir}/data
# Mandatory     : No
#-----------------------------------------------------------------------------
# datadir = "${basedir}/data"

#-----------------------------------------------------------------------------
# Name          : log_bin
# Datatype      : Boolean
# Scope         : Global
# Dynamic       : No
# Description   : Enables binary log
# Valid values  : 0, 1
# Default value : 1
# Mandatory     : No
#-----------------------------------------------------------------------------
# log_bin = 1

#-----------------------------------------------------------------------------
# Name          : log_bin_basename
# Datatype      : File name
# Scope         : Global
# Dynamic       : No
# Description   : Basedir of written binary log files
# Default value : "${datadir}/mysql-bin"
# Mandatory     : No
#-----------------------------------------------------------------------------
# log_bin_basename = "${datadir}/mysql-bin"

#-----------------------------------------------------------------------------
# Name          : log_bin_index
# Datatype      : File name
# Scope         : Global
# Dynamic       : No
# Description   : Index file of written binary log files
# Default value : "${datadir}/mysql-bin/mysql-bin.index"
# Mandatory     : No
#-----------------------------------------------------------------------------
# log_bin_index = "${datadir}/mysql-bin/mysql-bin.index"

#-----------------------------------------------------------------------------
# Name          : binlog_expire_logs_auto_purge
# Datatype      : Boolean
# Scope         : Global
# Dynamic       : Yes
# Description   : Enables or disables automatic purging of binary log files
# Valid values  : 0, 1
# Default value : 1
# Mandatory     : No
#-----------------------------------------------------------------------------
# binlog_expire_logs_auto_purge = 1 (未实现)

#-----------------------------------------------------------------------------
# Name          : binlog_expire_logs_seconds
# Datatype      : Integer
# Scope         : Global
# Dynamic       : Yes
# Description   : Sets the binary log expiration period in seconds. 
#                 After their expiration period ends, binary log files can be automatically removed. 
#                 Possible removals happen at startup and when the binary log is flushed
#                 The default binary log expiration period is 2592000 seconds, which equals 30 days (30*24*60*60 seconds).
# Default value : 2592000
# Minimum Value : 0
# Maximum Value : 4294967295
# Unit          : seconds
# Mandatory     : No
#-----------------------------------------------------------------------------
# binlog_expire_logs_seconds = 2592000 (未实现)

#-----------------------------------------------------------------------------
# Name          : gtid_mode
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : Controls whether GTID based logging is enabled and what type of transactions the logs can contain
#                 Aella Server as master only.
# Valid values  : "OFF", "ON"
# Default value : "OFF"
# Mandatory     : No
#-----------------------------------------------------------------------------
gtid_mode = "ON"

#-----------------------------------------------------------------------------
# Name          : skip_ssl
# Datatype      : Boolean
# Scope         : Global
# Dynamic       : No
# Description   : No SSL with connect to Aella Server.
# Valid values  : 0, 1
# Default value : 0
# Mandatory     : No
#-----------------------------------------------------------------------------
skip_ssl = 1

#-----------------------------------------------------------------------------
# Name          : ssl_ca
# Datatype      : File name
# Scope         : Global
# Dynamic       : Yes
# Description   : The path name of the Certificate Authority (CA) certificate file in PEM format. 
#                 The file contains a list of trusted SSL Certificate Authorities.
# Default value : None
# Mandatory     : No
#-----------------------------------------------------------------------------
ssl_ca = "${basedir}/ssl/ca.pem"

#-----------------------------------------------------------------------------
# Name          : ssl_cert
# Datatype      : File name
# Scope         : Global
# Dynamic       : Yes
# Description   : The path name of the server SSL public key certificate file in PEM format.
# Default value : None
# Mandatory     : No
#-----------------------------------------------------------------------------
ssl_cert = "${basedir}/ssl/server-cert.pem"

#-----------------------------------------------------------------------------
# Name          : ssl_key
# Datatype      : File name
# Scope         : Global
# Dynamic       : Yes
# Description   : The path name of the server SSL private key file in PEM format.
#                 For better security, use a certificate with an RSA key size of at least 2048 bits.
# Default value : None
# Mandatory     : No
#-----------------------------------------------------------------------------
ssl_key = "${basedir}/ssl/server-key.pem"

#-----------------------------------------------------------------------------
# Name          : rpl_semi_sync_slave_enabled
# Datatype      : Boolean
# Scope         : Global
# Dynamic       : Yes
# Description   : Whether semisynchronous replication is enabled on the replica server. Deprecated synonym for rpl_semi_sync_replica_enabled.
# Valid values  : 0, 1
# Default value : 0
# Mandatory     : No
#-----------------------------------------------------------------------------
# rpl_semi_sync_slave_enabled = 1

#-----------------------------------------------------------------------------
# Name          : rpl_semi_sync_replica_enabled
# Datatype      : Boolean
# Scope         : Global
# Dynamic       : Yes
# Description   : Whether semisynchronous replication is enabled on the replica server. 
# Valid values  : 0, 1
# Default value : 0
# Mandatory     : No
#-----------------------------------------------------------------------------
rpl_semi_sync_replica_enabled = 1

#-----------------------------------------------------------------------------
# Name          : replica_verify_checksum
# Datatype      : Boolean
# Scope         : Global
# Dynamic       : Yes
# Description   : Verify events checksum is enabled on the replica server. 
# Valid values  : 0, 1
# Default value : 1
# Mandatory     : No
#-----------------------------------------------------------------------------
# replica_verify_checksum = 1

#-----------------------------------------------------------------------------
# Name          : slient
# Datatype      : Boolean
# Scope         : Global
# Dynamic       : Yes
# Description   : Slient when replication as slave or replication as master server.
#                 Set 1 disabled output info level logs.
# Valid values  : 0, 1
# Default value : 0
# Mandatory     : No
#-----------------------------------------------------------------------------
# slient = 1

#-----------------------------------------------------------------------------
# Name          : wait_timeout
# Datatype      : Integer
# Scope         : Global, Session
# Dynamic       : Yes
# Description   : The number of seconds the server waits for activity on a noninteractive connection before closing it.
#                 Set 1 disabled output info level logs.
# Default value : 28800
# Minimum Value : 1
# Maximum Value : 2147483
# Unit          : seconds
# Mandatory     : No
#-----------------------------------------------------------------------------
wait_timeout = 28800


```


#### 1. 密码获取
Aella在初次启动后，在logs/aella.log日志会打印如下信息，用户名为root，端口默认为9527，密码为随机生成
```
A temporary password is generated for root@%: pXP2A1TLi0^c
```

#### 2. 登录
```
lbk@LBKdeMacBook-Pro ~ % mysql -uroot -p"4J-07~iaz:mm" -P9527
ERROR 2026 (HY000): TLS/SSL error: SSL is required, but the server does not support it


lbk@LBKdeMacBook-Pro ~ % mysql -uroot -p -P9527 -h127.0.0.1 --ssl-verify-server-cert=OFF
Enter password: 
Welcome to the MariaDB monitor.  Commands end with ; or \g.
Your MySQL connection id is 5
Server version: 5.7.34 Aella Server

Copyright (c) 2000, 2018, Oracle, MariaDB Corporation Ab and others.

Type 'help;' or '\h' for help. Type '\c' to clear the current input statement.

MySQL [(none)]> select version();
+-----------+
| version() |
+-----------+
| 5.7.34    |
+-----------+
1 row in set (0.004 sec)

MySQL [(none)]> 


lbk@LBKdeMacBook-Pro ~ % mysql/bin/mysql -uroot -p -P9527 -h127.0.0.1
Enter password: 
Welcome to the MySQL monitor.  Commands end with ; or \g.
Your MySQL connection id is 7
Server version: 5.7.34 Aella Server

Copyright (c) 2000, 2025, Oracle and/or its affiliates.

Oracle is a registered trademark of Oracle Corporation and/or its
affiliates. Other names may be trademarks of their respective
owners.

Type 'help;' or '\h' for help. Type '\c' to clear the current input statement.

mysql> select version();
+-----------+
| version() |
+-----------+
| 5.7.34    |
+-----------+
1 row in set (0.01 sec)

mysql> 
```


#### 3. 通过配置SSL证书登录
```
lbk@LBKdeMacBook-Pro ~ % mysql/bin/mysql -uroot -p -P9527 -h127.0.0.1 --ssl-ca=/Users/lbk/aella/ssl/ca.pem --ssl-key=/Users/lbk/aella/ssl/server-key.pem --ssl-cert=/Users/lbk/aella/ssl/server-cert.pem
Enter password: 
Welcome to the MySQL monitor.  Commands end with ; or \g.
Your MySQL connection id is 22
Server version: 5.7.34 Aella Server

Copyright (c) 2000, 2025, Oracle and/or its affiliates.

Oracle is a registered trademark of Oracle Corporation and/or its
affiliates. Other names may be trademarks of their respective
owners.

Type 'help;' or '\h' for help. Type '\c' to clear the current input statement.

mysql> select version();
+-----------+
| version() |
+-----------+
| 5.7.34    |
+-----------+
1 row in set (0.00 sec)

mysql> 


lbk@LBKdeMacBook-Pro ~ % mysql -uroot -p -P9527 -h127.0.0.1 --ssl-ca=/Users/lbk/aella/ssl/ca.pem --ssl-key=/Users/lbk/aella/ssl/server-key.pem --ssl-cert=/Users/lbk/aella/ssl/server-cert.pem
Enter password: 
Welcome to the MariaDB monitor.  Commands end with ; or \g.
Your MySQL connection id is 24
Server version: 5.7.34 Aella Server

Copyright (c) 2000, 2018, Oracle, MariaDB Corporation Ab and others.

Type 'help;' or '\h' for help. Type '\c' to clear the current input statement.

MySQL [(none)]> select version();
+-----------+
| version() |
+-----------+
| 5.7.34    |
+-----------+
1 row in set (0.003 sec)

MySQL [(none)]> 
```

#### 4. 支持命令

##### 4.1. show variables;

```
mysql> show variables
+-------------------------------+-------------------------------------------+
| Variable_name                 | Value                                     |
+-------------------------------+-------------------------------------------+
| basedir                       | ./                                        |
| binlog_file_cache_size        | 524288                                    |
| character_set_client          | utf8                                      |
| character_set_connection      | utf8                                      |
| character_set_results         | utf8                                      |
| datadir                       | ./data                                    |
| default_authentication_plugin | caching_sha2_password                     |
| gtid_binlog_pos               |                                           |
| gtid_current_pos              |                                           |
| gtid_domain_id                | 0                                         |
| gtid_executed                 | 28abedff-a519-11f0-9d06-5645cf394ffb:1-13 |
| gtid_mode                     | ON                                        |
| gtid_slave_pos                |                                           |
| log_bin                       | 1                                         |
| log_bin_basename              | ./data/mysql-bin                          |
| log_bin_index                 | ./data/mysql-bin/mysql-bin.index          |
| master_info_file              | ./data/master.info                        |
| max_allowed_packet            | 4000000                                   |
| port                          | 9527                                      |
| protocol_version              | 10                                        |
| replica_max_allowed_packet    | 102400                                    |
| replica_verify_checksum       | 0                                         |
| rpl_semi_sync_master_enabled  | 1                                         |
| rpl_semi_sync_master_timeout  | 10000                                     |
| rpl_semi_sync_replica_enabled | 1                                         |
| rpl_semi_sync_slave_enabled   | 1                                         |
| rpl_semi_sync_source_enabled  | 1                                         |
| server_id                     | 3                                         |
| server_uuid                   | fbbc29d1-79af-458e-9240-d69c6c54a203      |
| skip_ssl                      | false                                     |
| sm4_iv                        | ihWAEd74BdH0iT6F                          |
| sm4_key                       | D12NkCxycXsHcNjb                          |
| ssl_ca                        | ./ssl/ca.pem                              |
| ssl_cert                      | ./ssl/server-cert.pem                     |
| ssl_key                       | ./ssl/server-key.pem                      |
| sync_binlog                   |                                           |
| version                       | 5.7.34                                    |
| version_comment               | Aella Server                              |
+-------------------------------+-------------------------------------------+
38 rows in set (0.01 sec)

mysql> 
```

#### 4.2. Set sys variables and Set user defined variables
```
mysql> set @@global.server_id = 1234;
Query OK, 0 rows affected (0.00 sec)

mysql> select @@global.server_id;
+--------------------+
| @@global.server_id |
+--------------------+
| 1234               |
+--------------------+
1 row in set (0.01 sec)

mysql> select @@session.server_id;
+---------------------+
| @@session.server_id |
+---------------------+
| 3                   |
+---------------------+
1 row in set (0.00 sec)

mysql> select @@server_id;
+-------------+
| @@server_id |
+-------------+
| 3           |
+-------------+
1 row in set (0.00 sec)

mysql> set @aaa=1;
Query OK, 0 rows affected (0.00 sec)

mysql> select @aaa;
+------+
| @aaa |
+------+
| 1    |
+------+
1 row in set (0.00 sec)
```

#### 4.3. show processlist
```
+------+-------------+-----------------+------+----------+------+----------------------------------+------------------+
| Id   | User        | Host            | db   | Command  | Time | State                            | Info             |
+------+-------------+-----------------+------+----------+------+----------------------------------+------------------+
|    1 | system user |                 | NULL | Daemon   | NULL | Coordinator                      | NULL             |
|    2 | system user |                 | NULL | Slave_IO |    4 | Waiting for master to send event | NULL             |
|   22 | root        | 127.0.0.1:57477 | NULL | Query    |    0 | Init                             | show processlist |
+------+-------------+-----------------+------+----------+------+----------------------------------+------------------+
3 rows in set (0.01 sec)
```

#### 4.4. Replication Phase ( Slave/Replica )

***MySQL***
```
STOP SLAVE;

RESET MASTER;

RESET SLAVE;

set @@GLOBAL.gtid_executed='66d40f4c-a581-11f0-a509-0242ac110004:1-13:20';
select @@GLOBAL.gtid_executed;

CHANGE MASTER TO
MASTER_HOST='127.0.0.1',
MASTER_USER='root',
MASTER_PASSWORD='123456',
MASTER_AUTO_POSITION=1,
MASTER_PORT=3312;

START SLAVE;

```



***MariaDB***
```
STOP SLAVE;

RESET SLAVE;

SET GLOBAL gtid_slave_pos='0-1234567890-0';

CHANGE MASTER TO
MASTER_HOST='192.168.101.104',
MASTER_USER='root',
MASTER_PASSWORD='v4m:F2dt+#5e',
MASTER_SSL_VERIFY_SERVER_CERT=0,
MASTER_PORT=9527,
MASTER_USE_GTID = slave_pos;

START SLAVE;

```

#### 4.5 show slave status

```
MySQL [(none)]> show slave status\G
*************************** 1. row ***************************
                Slave_IO_State: NULL
                   Master_Host: 127.0.0.1
                   Master_User: root
                   Master_Port: 3312
                 Connect_Retry: 10
               Master_Log_File: mysql-bin.000001
           Read_Master_Log_Pos: 4116
                Relay_Log_File: NULL
                 Relay_Log_Pos: NULL
         Relay_Master_Log_File: NULL
              Slave_IO_Running: YES
             Slave_SQL_Running: NO
               Replicate_Do_DB: NULL
           Replicate_Ignore_DB: NULL
            Replicate_Do_Table: NULL
        Replicate_Ignore_Table: NULL
       Replicate_Wild_Do_Table: NULL
   Replicate_Wild_Ignore_Table: NULL
                    Last_Errno: NULL
                    Last_Error: NULL
                  Skip_Counter: NULL
           Exec_Master_Log_Pos: NULL
               Relay_Log_Space: NULL
               Until_Condition: NULL
                Until_Log_File: NULL
                 Until_Log_Pos: NULL
            Master_SSL_Allowed: NULL
            Master_SSL_CA_File: NULL
            Master_SSL_CA_Path: NULL
               Master_SSL_Cert: NULL
             Master_SSL_Cipher: NULL
                Master_SSL_Key: NULL
         Seconds_Behind_Master: 0
 Master_SSL_Verify_Server_Cert: NULL
                 Last_IO_Errno: 0
                 Last_IO_Error: 
                Last_SQL_Errno: NULL
                Last_SQL_Error: NULL
   Replicate_Ignore_Server_Ids: NULL
              Master_Server_Id: 1234567891
                Master_SSL_Crl: NULL
            Master_SSL_Crlpath: NULL
                    Using_Gtid: No
                   Gtid_IO_Pos: 
       Replicate_Do_Domain_Ids: NULL
   Replicate_Ignore_Domain_Ids: NULL
                 Parallel_Mode: NULL
                     SQL_Delay: NULL
           SQL_Remaining_Delay: NULL
       Slave_SQL_Running_State: NULL
              Slave_DDL_Groups: NULL
Slave_Non_Transactional_Groups: NULL
    Slave_Transactional_Groups: NULL
          Replicate_Rewrite_DB: NULL
1 row in set (0.006 sec)
```

### 5. 复制Slave日志

```
03 13 03:13:33.865  INFO 140056085236480 aella::mysqld:223        : Aella Server listen on 0.0.0.0:9527...
03 13 03:13:33.866  INFO 140056043980480 aella::rpl:166           : The retry-count(maximum-retries) is unset, default set to 86400
03 13 03:13:33.866  INFO 140056043980480 aella::rpl:177           : The connect-retry(retry-time) is unset, default set to 60
03 13 03:13:33.866  INFO 140056043980480 aella::rpl:519           : Start I/O thread, loop...
03 13 03:13:33.866  INFO 140056043980480 aella::rpl::slave:239    : SET time_zone = '+00:00'
03 13 03:13:33.866  INFO 140056043980480 aella::rpl::slave:244    : The heartbeat-period is unset, default set to 30000001024
03 13 03:13:33.867  INFO 140056043980480 aella::rpl::slave:351    : Connecting to root@172.17.0.5:3306...
03 13 03:13:33.876  INFO 140056069146304 aella::rpl::slave:441    : Connected to root@172.17.0.5:3306, MariaDB Server 10.3.39
03 13 03:13:33.876  INFO 140056069146304 aella::rpl::slave:779    : Slave I/O thread: Start asynchronous replication to master 'root@172.17.0.5:3306' in log 'mysql-bin.000014' at position 524307879
03 13 03:13:33.878  INFO 140056031397568 ogrcc::grapi::core:1066  : [slave] Connecting to oGRecorder Server 172.17.0.4:19225...
03 13 03:13:33.903  INFO 140056031397568 ogrcc::grapi::core:1089  : [slave] Connected to 172.17.0.4:19225, oGRecorder Server disk info: [ size=33702133760, used=33702133760, avail=0, use%=100.00 ]
03 13 03:13:34.026  INFO 140056069146304 aella::rpl::slave:1198   : Rotated log to mysql-bin.000014 4
03 13 03:13:34.026  INFO 140056069146304 aella::rpl::slave:1534   : Semi-sync status off
03 13 03:13:46.885  INFO 140056039786176 aella::rpl::slave:1168   : Estimated speed: 42669 KB/s, file: mysql-bin.000014, elapsed: 12s, io-wait: 10s, write: 11s
03 13 03:13:46.897  INFO 140056069146304 aella::rpl::slave:1198   : Rotated log to mysql-bin.000015 4


```

### 6. 复制Master日志

#### 6.1 通过Slave FILE_POS方式启动复制

```
RESET MASTER;

STOP SLAVE;

RESET SLAVE;

CHANGE MASTER TO
MASTER_HOST='192.168.101.104',
MASTER_USER='root',
MASTER_PASSWORD='pXP2A1TLi0^c',
MASTER_AUTO_POSITION=0,
MASTER_LOG_FILE='mysql-bin.000001',
MASTER_LOG_POS=4,
MASTER_PORT=9527;

START SLAVE;

```

#### 6.2 通过Slave GTID方式启动复制

```
RESET MASTER;

STOP SLAVE;

RESET SLAVE;

CHANGE MASTER TO
MASTER_HOST='192.168.101.104',
MASTER_USER='root',
MASTER_PASSWORD='pXP2A1TLi0^c',
MASTER_AUTO_POSITION=1,
MASTER_PORT=9527;

START SLAVE;


-----当遇到这种情况时： Authentication plugin 'caching_sha2_password' reported error: Authentication requires secure connection. 
STOP SLAVE;

RESET SLAVE;

CHANGE MASTER TO
MASTER_HOST='192.168.101.110',
MASTER_USER='root',
MASTER_PASSWORD='4J-07~iaz:mm',
MASTER_AUTO_POSITION=0,
MASTER_LOG_FILE='mysql-bin.000001',
MASTER_LOG_POS=4,
MASTER_PORT=9527,
get_master_public_key=1;   <<<<

START SLAVE;

```

#### 6.3 查看Aella Master日志

```

11 02 13:12:53.361  INFO 304873 aella: Switch to binlog dump stream with filename "mysql-bin.000001" and pos 4
11 02 13:12:53.364  INFO 304873 aella: Event 0x04 at mysql-bin.000001 4, sent
11 02 13:12:53.364  INFO 304873 aella: Event 0x0f at mysql-bin.000001 256, sent
11 02 13:12:53.364  INFO 304873 aella: Event 0xa3 at mysql-bin.000001 285, sent
11 02 13:12:53.365  INFO 304873 aella: Event 0xa1 at mysql-bin.000001 328, sent
11 02 13:12:53.365  INFO 304873 aella: Event 0xa2 at mysql-bin.000001 370, sent, Gtid 0-3434567890-1
11 02 13:12:53.365  INFO 304873 aella: Event 0x02 at mysql-bin.000001 459, sent
11 02 13:12:53.366  INFO 304873 aella: Event 0xa2 at mysql-bin.000001 501, sent, Gtid 0-3434567890-2
11 02 13:12:53.366  INFO 304873 aella: Event 0x02 at mysql-bin.000001 684, sent
11 02 13:12:53.367  INFO 304873 aella: Event 0xa2 at mysql-bin.000001 726, sent, Gtid 0-3434567890-3
11 02 13:12:53.367  INFO 304873 aella: Event 0x02 at mysql-bin.000001 846, sent
11 02 13:12:53.368  INFO 304873 aella: Semi-sync disabled
11 02 13:12:53.368  INFO 304873 aella: Event 0x10 at mysql-bin.000001 877, sent
11 02 13:12:53.369  INFO 304873 aella: Event 0xa2 at mysql-bin.000001 919, sent, Gtid 0-3434567890-4
11 02 13:12:53.370  INFO 304873 aella: Event 0x02 at mysql-bin.000001 1039, sent
11 02 13:12:53.370  INFO 304873 aella: Semi-sync disabled
11 02 13:12:53.370  INFO 304873 aella: Event 0x10 at mysql-bin.000001 1070, sent
11 02 13:12:53.371  INFO 304873 aella: Event 0xa2 at mysql-bin.000001 1112, sent, Gtid 0-3434567890-5
11 02 13:12:53.371  INFO 304873 aella: Event 0x02 at mysql-bin.000001 1232, sent
11 02 13:12:53.372  INFO 304873 aella: Semi-sync disabled
11 02 13:12:53.372  INFO 304873 aella: Event 0x10 at mysql-bin.000001 1263, sent
11 02 13:12:53.372  INFO 304873 aella: Event 0xa2 at mysql-bin.000001 1305, sent, Gtid 0-3434567890-6
11 02 13:12:53.373  INFO 304873 aella: Event 0x02 at mysql-bin.000001 1425, sent
11 02 13:12:53.373  INFO 304873 aella: Semi-sync disabled
11 02 13:12:53.373  INFO 304873 aella: Event 0x10 at mysql-bin.000001 1456, sent
11 02 13:12:53.374  INFO 304873 aella: Event 0xa2 at mysql-bin.000001 1498, sent, Gtid 0-3434567890-7
11 02 13:12:53.375  INFO 304873 aella: Event 0x02 at mysql-bin.000001 1618, sent
11 02 13:12:53.376  INFO 304873 aella: Semi-sync disabled
11 02 13:12:53.377  INFO 304873 aella: Event 0x10 at mysql-bin.000001 1649, sent
11 02 13:12:53.377  INFO 304873 aella: Event 0xa2 at mysql-bin.000001 1691, sent, Gtid 0-3434567890-8
11 02 13:12:53.378  INFO 304873 aella: Event 0x02 at mysql-bin.000001 1811, sent
11 02 13:12:53.379  INFO 304873 aella: Semi-sync disabled
11 02 13:12:53.379  INFO 304873 aella: Event 0x10 at mysql-bin.000001 1842, sent
11 02 13:12:53.379  INFO 304873 aella: Event 0xa2 at mysql-bin.000001 1884, sent, Gtid 0-3434567890-9
11 02 13:12:53.380  INFO 304873 aella: Event 0x02 at mysql-bin.000001 2004, sent

```

### 7. 基准测试（吞吐量、延时--暂无法测试）
***吞吐量测试：***
  写入定量的binlog，启动复制，同步完成后，计算平均速度

***延时测试：***
  暂无


| 硬件环境 | 配置 |
|---------|-----:|
| 处理器 | 2.4 GHz 四核Intel Core i5 |
| 内存 | 16 GB 2133 MHz LPDDR3 |
| Aella运行环境 | MacOs 15.7.2/openEuler-Docker |
| 数据库配置 | 268435456 (256MB)-Docker |
| HW oGRecorder Server | Clusterless Docker |



| 数据库版本 | 测试模型 | Binlog Format | 测试表 | 压测时间 | 担任角色 | 测试日志量 | 最高吞吐量 | 平均吞吐量 | features |
|:-------:|---------|---------|-------:|------|-----|-----|--------|--------|--------|
| 10.3.39 | sysbench |row| 10 tables with   4 columns| 3600s | Slave | 3GB | 38.46 MB/s | 36.23 MB/s | default |
| 10.3.39 | sysbench |row| 10 tables with   4 columns| 1100s | Slave | 1.24GB | 23.80 MB/s | 23.12 MB/s | ogr |
| 10.3.39 | sysbench |row| 10 tables with   5 columns| 3600s | Slave | 3.2GB | 33.33 MB/s | 29.89 MB/s | default |
| 10.3.39 | sysbench |row| 10 tables with   4 columns| 1800s | Slave | 4.3GB | 35.70 MB/s | 32.65 MB/s | ogr |
| 10.3.39 | sysbench |row| 10 tables with  10 columns| 1800s | Slave | 4.9GB | 100.00 MB/s | No-Collected | default |
| 10.3.39 | sysbench |row| 10 tables with  10 columns| 1800s | Slave | 4.9GB | 35.71 MB/s | No-Collected | default |
| 10.3.39 | sysbench |row| 10 tables with  30 columns| 1200s | Slave | 10GB | 250.00 MB/s | 192.86 MB/s | default |
| 10.3.39 | sysbench |row| 10 tables with 100 columns| 600s | Slave | 5.68GB | 500.00 MB/s | 303.05 MB/s | default |


```

STOP SLAVE;
reset slave;
CHANGE MASTER TO
MASTER_HOST='127.0.0.1',
MASTER_USER='root',
MASTER_PASSWORD='123456',
MASTER_PORT=44008,
MASTER_LOG_FILE = 'mysql-bin.000001',
MASTER_LOG_POS = 4;
START SLAVE;
```

| 数据库版本 | 测试模型 | Binlog Format | 测试表 | 压测时间 | 担任角色 | 测试日志量 | 最高吞吐量 | 平均吞吐量 | features |
|:-------:|---------|---------|-------:|------|-----|-----|--------|--------|--------|
| 10.3.39 | sysbench |row| 10 tables with   4 columns| 3600s | Master | 3GB | 23.81 MB/s | 20.89 MB/s | default |
| 10.3.39 | sysbench |row| 10 tables with   4 columns| 1100s | Master | 1.24GB | 41.66 MB/s | 40.82 MB/s | ogr |
| 10.3.39 | sysbench |row| 10 tables with   5 columns| 3600s | Master | 3.2GB | 23.81 MB/s | 22.22 MB/s | default |
| 10.3.39 | sysbench |row| 10 tables with  10 columns| 1800s | Master | 4.9GB | 62.50 MB/s | 52.35 MB/s | default |
| 10.3.39 | sysbench |row| 10 tables with  30 columns| 1200s | Master | 10GB | 125.00 MB/s | 78.10 MB/s | default |
| 10.3.39 | sysbench |row| 10 tables with 100 columns| 600s | Master | 5.68GB | 166.67 MB/s | 145.54 MB/s | default |


%CPU: 40 ~ 50

```
STOP SLAVE;
reset slave;
CHANGE MASTER TO
MASTER_HOST='192.168.101.118',
MASTER_USER='root',
MASTER_PASSWORD='tw84p/VI0e#P',
MASTER_PORT=9527,
MASTER_LOG_FILE = 'mysql-bin.000001',
MASTER_LOG_POS = 4;
START SLAVE io_thread;
```



### 8. 高可用测试
测试要点：高可用后是否可能继续复制，且不丢失数据


### 9. 多源复制

```


CHANGE MASTER TO
MASTER_HOST='127.0.0.1',
MASTER_USER='root',
MASTER_PASSWORD='123456',
MASTER_AUTO_POSITION=1,
MASTER_PORT=4310;
START SLAVE;



CHANGE MASTER TO
MASTER_HOST='127.0.0.1',
MASTER_USER='root',
MASTER_PASSWORD='123456',
MASTER_AUTO_POSITION=1,
MASTER_PORT=5310
for channel '5310';
START SLAVE for channel '5310';



SET GLOBAL gtid_slave_pos='0-2234567890-0';
CHANGE MASTER TO
MASTER_HOST='127.0.0.1',
MASTER_USER='root',
MASTER_PASSWORD='123456',
MASTER_PORT=5510,
MASTER_USE_GTID = slave_pos
for channel '5510';
START SLAVE for channel '5510';




MySQL [(none)]> show slave status\G
*************************** 1. row ***************************
               Slave_IO_State: Waiting for master to send event
                  Master_Host: 127.0.0.1
                  Master_User: root
                  Master_Port: 4310
                Connect_Retry: 60
              Master_Log_File: mysql-bin.000002
          Read_Master_Log_Pos: 508
               Relay_Log_File: NULL
                Relay_Log_Pos: 4
        Relay_Master_Log_File: NULL
             Slave_IO_Running: YES
            Slave_SQL_Running: NO
              Replicate_Do_DB: NULL
          Replicate_Ignore_DB: NULL
           Replicate_Do_Table: NULL
       Replicate_Ignore_Table: NULL
      Replicate_Wild_Do_Table: NULL
  Replicate_Wild_Ignore_Table: NULL
                   Last_Errno: 0
                   Last_Error: NULL
                 Skip_Counter: NULL
          Exec_Master_Log_Pos: 0
              Relay_Log_Space: NULL
              Until_Condition: NULL
               Until_Log_File: NULL
                Until_Log_Pos: 0
           Master_SSL_Allowed: NULL
           Master_SSL_CA_File: NULL
           Master_SSL_CA_Path: NULL
              Master_SSL_Cert: NULL
            Master_SSL_Cipher: NULL
               Master_SSL_Key: NULL
        Seconds_Behind_Master: 0
Master_SSL_Verify_Server_Cert: NULL
                Last_IO_Errno: 0
                Last_IO_Error: 
               Last_SQL_Errno: 0
               Last_SQL_Error: NULL
  Replicate_Ignore_Server_Ids: NULL
             Master_Server_Id: 1234567891
                  Master_UUID: dd9dac9c-b1b7-11f0-9433-ced4aa7bfc6d
             Master_Info_File: NULL
                    SQL_Delay: NULL
          SQL_Remaining_Delay: NULL
      Slave_SQL_Running_State: NULL
           Master_Retry_Count: NULL
                  Master_Bind: NULL
      Last_IO_Error_Timestamp: NULL
     Last_SQL_Error_Timestamp: NULL
               Master_SSL_Crl: NULL
           Master_SSL_Crlpath: NULL
           Retrieved_Gtid_Set: 28abedff-a519-11f0-9d06-5645cf394ffb:1-3,dd9dac9c-b1b7-11f0-9433-ced4aa7bfc6d:1-13
            Executed_Gtid_Set: NULL
                Auto_Position: 1
         Replicate_Rewrite_DB: NULL
                 Channel_Name: NULL
           Master_TLS_Version: NULL
1 row in set (0.021 sec)

MySQL [(none)]> show slave status for channel '5310'\G
*************************** 1. row ***************************
               Slave_IO_State: Waiting for master to send event
                  Master_Host: 127.0.0.1
                  Master_User: root
                  Master_Port: 5310
                Connect_Retry: 60
              Master_Log_File: mysql-bin.000002
          Read_Master_Log_Pos: 197
               Relay_Log_File: NULL
                Relay_Log_Pos: 4
        Relay_Master_Log_File: NULL
             Slave_IO_Running: YES
            Slave_SQL_Running: NO
              Replicate_Do_DB: NULL
          Replicate_Ignore_DB: NULL
           Replicate_Do_Table: NULL
       Replicate_Ignore_Table: NULL
      Replicate_Wild_Do_Table: NULL
  Replicate_Wild_Ignore_Table: NULL
                   Last_Errno: 0
                   Last_Error: NULL
                 Skip_Counter: NULL
          Exec_Master_Log_Pos: 0
              Relay_Log_Space: NULL
              Until_Condition: NULL
               Until_Log_File: NULL
                Until_Log_Pos: 0
           Master_SSL_Allowed: NULL
           Master_SSL_CA_File: NULL
           Master_SSL_CA_Path: NULL
              Master_SSL_Cert: NULL
            Master_SSL_Cipher: NULL
               Master_SSL_Key: NULL
        Seconds_Behind_Master: 0
Master_SSL_Verify_Server_Cert: NULL
                Last_IO_Errno: 0
                Last_IO_Error: 
               Last_SQL_Errno: 0
               Last_SQL_Error: NULL
  Replicate_Ignore_Server_Ids: NULL
             Master_Server_Id: 1234567891
                  Master_UUID: 5361dfa2-b1b9-11f0-ae67-9673fa3a44e8
             Master_Info_File: NULL
                    SQL_Delay: NULL
          SQL_Remaining_Delay: NULL
      Slave_SQL_Running_State: NULL
           Master_Retry_Count: NULL
                  Master_Bind: NULL
      Last_IO_Error_Timestamp: NULL
     Last_SQL_Error_Timestamp: NULL
               Master_SSL_Crl: NULL
           Master_SSL_Crlpath: NULL
           Retrieved_Gtid_Set: 5361dfa2-b1b9-11f0-ae67-9673fa3a44e8:1-22
            Executed_Gtid_Set: NULL
                Auto_Position: 1
         Replicate_Rewrite_DB: NULL
                 Channel_Name: 5310
           Master_TLS_Version: NULL
1 row in set (0.029 sec)
```








------------------------------------------------------分割线------------------------------------------------------------- <br/>
--------------------------------------------------------FQA-------------------------------------------------------------

***问题1：Mariadb客户端连接 Aella Server 为什么会报错： ERROR 2000 (HY000): Unknown or undefined error code (2000) ？***  <br/>
***客户端版本：*** <br/>
***mysql  Ver 15.1 Distrib 10.3.39-MariaDB, for Linux (x86_64) using readline 5.1*** <br/>


```
答复1：Mariadb低版本客户端不兼容 Aella Server默认认证插件，Aella Server为caching_sha2_password；
该插件在mysql 8.0+支持，Mariadb不支持，登录时需要指定认证插件为mysql_native_password
用法：--default-auth=mysql_native_password

[root@dsg234: ~]# mysql -uroot -p"xxxxxx" -P9527  -h127.0.0.1 
ERROR 2000 (HY000): Unknown or undefined error code (2000)
[root@dsg234: ~]# mysql -uroot -p"xxxxx" -P9527  -h127.0.0.1  --default-auth=mysql_native_password
Welcome to the MariaDB monitor.  Commands end with ; or \g.
Your MySQL connection id is 3
Server version: 10.0.0 Aella Server

Copyright (c) 2000, 2018, Oracle, MariaDB Corporation Ab and others.

Type 'help;' or '\h' for help. Type '\c' to clear the current input statement.

MySQL [(none)]> show variables;
+-------------------------------+--------------------------------------+
| Variable_name                 | Value                                |
+-------------------------------+--------------------------------------+
| basedir                       | /root/aella                          |
| binlog_checksum               | CRC32                                |
| binlog_expire_logs_auto_purge | 1                                    |
| binlog_expire_logs_seconds    | 2592000                              |
| binlog_file_cache_size        | 524288                               |
| character_set_client          | utf8                                 |
| character_set_connection      | utf8                                 |
| character_set_results         | utf8                                 |
| datadir                       | ./data                               |
| default_authentication_plugin | caching_sha2_password                |
| gtid_binlog_pos               |                                      |
| gtid_current_pos              |                                      |
| gtid_domain_id                | 0                                    |
| gtid_executed                 |                                      |
| gtid_mode                     | ON                                   |
| gtid_slave_pos                |                                      |
| log_bin                       | 1                                    |
| log_bin_basename              | ./data/mysql-bin                     |
| log_bin_index                 | ./data/mysql-bin/mysql-bin.index     |
| master_info_file              | ./data/master.info                   |
| max_allowed_packet            | 4000000                              |
| port                          | 9527                                 |
| protocol_version              | 10                                   |
| replica_max_allowed_packet    | 67108864                             |
| replica_verify_checksum       | 1                                    |
| rpl_semi_sync_master_enabled  | 1                                    |
| rpl_semi_sync_master_timeout  | 10000                                |
| rpl_semi_sync_replica_enabled | 1                                    |
| rpl_semi_sync_slave_enabled   | 1                                    |
| rpl_semi_sync_source_enabled  | 1                                    |
| server_id                     | 9527                                 |
| server_uuid                   | 744090e8-b43f-4139-85b8-02ea58cbacda |
| skip_ssl                      | 1                                    |
| slave_status_file             | ./data/ss.bin                        |
| slient                        | 0                                    |
| sm4_iv                        | ihWAEd74BdH0iT6F                     |
| sm4_key                       | D12NkCxycXsHcNjb                     |
| ssl_ca                        | /root/aella/ssl/ca.pem               |
| ssl_cert                      | /root/aella/ssl/server-cert.pem      |
| ssl_key                       | /root/aella/ssl/server-key.pem       |
| sync_binlog                   | 1                                    |
| version                       | 10.0.0                               |
| version_comment               | Aella Server                         |
| wait_timeout                  | 28800                                |
+-------------------------------+--------------------------------------+
44 rows in set (0.004 sec)

MySQL [(none)]> 

```


### 10. 压缩事务
#### 10.1 MySQL压缩事务，版本需要 >= 8.0.20

```
必配参数：
binlog_transaction_compression = 1
gtid_mode=ON
enforce_gtid_consistency=1
```

#### 10.2 Mariadb压缩事务，版本需要 >= 10.3.0，低于10.3.0版本未验证是否有效

```
压缩事务测试：默认256个字节才会压缩，但数据库会拆分多个事件，可将256调整为32个字节进行测试
set gloabl log_bin_compress = 1;
set global log_bin_compress_min_len=32;

```



### 不支持的特性：
#### 1. MySQL 数据库 CHANGE REPLICATION SOURCE 或 CHANGE MASTER 支持参数
```
CHANGE REPLICATION SOURCE TO option [, option] ... [ channel_option ]

```
  | option | 支持情况 |
  |-----------------------|-----:|
  | SOURCE_BIND = 'interface_name' | 不支持
  | SOURCE_HOST = 'host_name'      | 支持
  | SOURCE_USER = 'user_name'     | 支持
  | SOURCE_PASSWORD = 'password'  | 支持
  | SOURCE_PORT = port_num  | 支持
  | PRIVILEGE_CHECKS_USER = {NULL, 'account'}  | 不支持
  | REQUIRE_ROW_FORMAT = {0, 1}  | 不支持
  | REQUIRE_TABLE_PRIMARY_KEY_CHECK = {STREAM, ON, OFF, GENERATE}  | 不支持
  | ASSIGN_GTIDS_TO_ANONYMOUS_TRANSACTIONS = {OFF, LOCAL, uuid} | 不支持
  | SOURCE_LOG_FILE = 'source_log_name' | 支持
  | SOURCE_LOG_POS = source_log_pos | 支持
  | SOURCE_AUTO_POSITION = {0, 1}  | 支持
  | RELAY_LOG_FILE = 'relay_log_name' | 不支持
  | RELAY_LOG_POS = relay_log_pos | 不支持
  | SOURCE_HEARTBEAT_PERIOD = interval  | 支持
  | SOURCE_CONNECT_RETRY = interval | 支持
  | SOURCE_RETRY_COUNT = count  | 支持
  | SOURCE_CONNECTION_AUTO_FAILOVER = {0, 1} | 不支持
  | SOURCE_DELAY = interval  | 不支持
  | SOURCE_COMPRESSION_ALGORITHMS = 'algorithm[,algorithm][,algorithm]'  | 不支持
  | SOURCE_ZSTD_COMPRESSION_LEVEL = level  | 不支持
  | SOURCE_SSL = {0, 1}  | 支持
  | SOURCE_SSL_CA = 'ca_file_name'  | 支持
  | SOURCE_SSL_CAPATH = 'ca_directory_name' | 不支持
  | SOURCE_SSL_CERT = 'cert_file_name' | 支持
  | SOURCE_SSL_CRL = 'crl_file_name'  | 不支持
  | SOURCE_SSL_CRLPATH = 'crl_directory_name' | 不支持
  | SOURCE_SSL_KEY = 'key_file_name'  | 支持
  | SOURCE_SSL_CIPHER = 'cipher_list' | 不支持
  | SOURCE_SSL_VERIFY_SERVER_CERT = {0, 1} | 支持
  | SOURCE_TLS_VERSION = 'protocol_list'  | 不支持
  | SOURCE_TLS_CIPHERSUITES = 'ciphersuite_list'  | 不支持
  | SOURCE_PUBLIC_KEY_PATH = 'key_file_name'  | 支持
  | GET_SOURCE_PUBLIC_KEY = {0, 1} | 支持
  | NETWORK_NAMESPACE = 'namespace' | 不支持
  | IGNORE_SERVER_IDS = (server_id_list), | 不支持
  | GTID_ONLY = {0, 1} | 不支持
  |     FOR CHANNEL channel | 支持



#### 2. MariaDB 数据库 CHANGE REPLICATION SOURCE 或 CHANGE MASTER 支持参数
```
CHANGE MASTER ['connection_name'] TO master_def  [, master_def] ... 
  
```
  | option | 支持情况 |
  |-----------------------|-----:|
  | MASTER_BIND = 'interface_name' | 不支持
  | MASTER_HOST = 'host_name' | 支持
  | MASTER_USER = 'user_name' | 支持
  | MASTER_PASSWORD = 'password' | 支持
  | MASTER_PORT = port_num | 支持
  | MASTER_CONNECT_RETRY = interval | 支持
  | MASTER_HEARTBEAT_PERIOD = interval | 支持
  | MASTER_LOG_FILE = 'master_log_name' | 支持
  | MASTER_LOG_POS = master_log_pos | 支持
  | RELAY_LOG_FILE = 'relay_log_name' | 不支持
  | RELAY_LOG_POS = relay_log_pos | 不支持
  | MASTER_DELAY = interval | 不支持
  | MASTER_SSL = {0, 1} | 支持
  | MASTER_SSL_CA = 'ca_file_name' | 支持
  | MASTER_SSL_CAPATH = 'ca_directory_name' | 不支持
  | MASTER_SSL_CERT = 'cert_file_name' | 支持
  | MASTER_SSL_CRL = 'crl_file_name' | 不支持
  | MASTER_SSL_CRLPATH = 'crl_directory_name' | 不支持
  | MASTER_SSL_KEY = 'key_file_name' | 支持
  | MASTER_SSL_CIPHER = 'cipher_list' | 不支持
  | MASTER_SSL_VERIFY_SERVER_CERT = {0, 1} | 支持
  | MASTER_USE_GTID = {current_pos, slave_pos, no} | 支持
  | MASTER_DEMOTE_TO_SLAVE = bool | 不支持
  | IGNORE_SERVER_IDS = (server_id_list) | 不支持
  | DO_DOMAIN_IDS = ([N,..]) | 不支持
  | IGNORE_DOMAIN_IDS = ([N,..]) | 不支持
  | MASTER_RETRY_COUNT = long | 支持
  | [FOR CHANNEL 'channel_name'] | 支持

#### 3. Aella Server作为 Mariadb的源端的时候,需要将skip_ssl设置为0,否则连接会失败
```
root@960cefe05d1c:/# mariadb -h172.20.10.xx -uroot -P9527
ERROR 2026 (HY000): TLS/SSL error: SSL is required, but the server does not support it
```

### 4. Aella Server作为 MySQL的源端的时候,如果skip_ssl设置为1，并使用如下连接方式，会报如下错误：
bash-5.1# mysql -h172.17.0.2 -p",EwOX/p5aaKf" -uroot -P9527
mysql: [Warning] Using a password on the command line interface can be insecure.
ERROR 2061 (HY000): Authentication plugin 'caching_sha2_password' reported error: Authentication requires secure connection.

解决方式：
1. 添加--get-server-public-key参数，即连接方式如下
  mysql -h172.17.0.2 -p",EwOX/p5aaKf" -uroot -P9527 --get-server-public-key
  
2. Aella Server配置 set global skip_ssl = 0 和 在配置文件中 配置 aella.toml: skip_ssl = 0

###


### 专攻问题：
#### 1. 通过不同的模块引入实现，难度：大
#### 2. binlog日志校验功能
#### 3. binlog日志对比功能
#### 4. binlog日志解析功能


### 频繁主备切换+重启极端条件下，可能会导致Previous-GTIDs记录不对
### 

