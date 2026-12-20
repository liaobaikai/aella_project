
## ***Aella Server for Oracle***
通过Rust语言自主研发的Oracle数据库模拟器，主要用于担任备库角色，获取主库传输的redo日志。

### 1. Oracle原生ADG LOG_ARCHIVE_DEST_n 属性支持情况

```
参数组合场景1：LGWR SYNC
参数组合场景2：LGWR ASYNC
参数组合场景3：ARCH ASYNC -- 只读取归档，无法读取当前日志组
参数组合场景4：ARCH SYNC  -- 只读取归档，无法读取当前日志组
```

| Oracle Version | Representative Version | LGWR | ARCH | SYNC | ASYNC | COMPRESSION | AFFIRM | NET_TIMEOUT |
|---------|:----:|:---------------:|:-----------:|:----:|:----:|:----:|:----:|:----:|
| Oracle 10g Release 1 | - |  - | - | - | - | x | - | - |
| Oracle 10g Release 2 | 10.2.0.5 | √ | √ | √ | √ | x | - | √ |
| Oracle 11g Release 1 | 11.1.0.6 | - | - | - | - | - | - | - | - | - |
| Oracle 11g Release 2 | 11.2.0.4 | √ | √ | √ | √ | √ | √ | √ |
| Oracle 12c Release 1 | - | - | - | - | - | - | - | - | - | - |
| Oracle 12c Release 2 = 12.2.0.1 | 12.2.0.1 | √ | √ | √ | √ | √ | √ | √ |
| Oracle 18c = 12.2.0.2 | - | - | - | - | - | - | - | - | - | - |
| Oracle 19c = 12.2.0.3 | 19.3.0.0 | √ | √ | √ | √ | √ | √ | √ |
| Oracle 21c = 12.2.0.4 | - | - | - | - | - | - | - | - |

***测试镜像：***<br>
`docker pull registry.cn-hangzhou.aliyuncs.com/baikai/oracle:10.2.0.5-ee` <br>
`docker pull registry.cn-hangzhou.aliyuncs.com/baikai/oracle:11.2.0.4-ee` <br>
`docker pull registry.cn-hangzhou.aliyuncs.com/baikai/oracle:12.2.0.1-ee` <br>
`docker pull registry.cn-hangzhou.aliyuncs.com/baikai/oracle:19.3.0-ee` <br>
`docker pull registry.cn-hangzhou.aliyuncs.com/lhrbest/oracle18clhr_rpm_db` <br>
`docker pull container-registry.oracle.com/database/free:latest` <br>

### 2. 软件设计思路
```mermaid
sequenceDiagram
  participant c as Oracle Database
  participant s as Aella Server
  c ->> s: (CLIENT_LNS) Connect
  s ->> c: Accept
  c ->> s: (CLIENT_LNS) SNS/Set Protocol/DataTypes
  s ->> c: Ok
  c ->> s: (CLIENT_LNS) OSESSKEY
  s ->> c: SESSKEY Response
  c ->> s: (CLIENT_LNS) OAUTH
  s ->> c: AUTH Response
  c ->> s: (CLIENT_LNS) RFS ATTACH/CREATE/WRITE
  s ->> s: Decompress
  s ->> s: Write blocks 
  
```


### 3. 通用认证流程
```mermaid
sequenceDiagram
  participant c as Client
  participant s as Aella Server
  c ->> s: TCP 
  s ->> c: establish
  c ->> s: Connect(1)
  s ->> c: Resend
  c ->> s: Connect(2)
  s ->> c: Accept
  c ->> s: OOB marker
  c ->> s: SNS (Secure Network Service)
  s ->> c: SNS (Secure Network Service)
  c ->> s: Data (Set Protocol)
  s ->> c: Data (Set Protocol)
  c ->> s: Data (Set Datatypes)
  s ->> c: Data (Set Datatypes)
  c ->> s: Data
  s ->> c: Data (Set Protocol)
  c ->> s: Data (User OCI Functions)
  s ->> c: Data (AUTH_SESSKEY ... ) read orapw<ORACLE_SID>
  c ->> s: Data (AUTH_SESSKEY, AUTH_PASSWORD, ...)
  s ->> c: Data packet1=(..., AUTH_SVR_RESPONSE, ... ) 
  s ->> c: Data packet2=(..., AUTH_MAX_IDEN_LENGTH, ... )
  c ->> s: Data (piggyback) --> Auth completed
  s ->> c: Data (banner)
  c ->> s: Data (DECODE(USER,'XS$NULL',XS_SYS_CONTEXT('XS$SESSION','USERNAME'),USER))
  s ->> c: Data (Describe Information)
  c ->> s: Data (User OCI Functions[Fetch a Row])
  s ->> c: Data (Status)
  c ->> s: Data (piggyback= ... DBMS_APPLICATION_INFO.SET_MODLE ...)
  s ->> c: Data
  c ->> s: Data (piggyback)
  s ->> c: Data (Function completed)
  c ->> s: Data (commit)
  s ->> c: Data (Function completed)
```

### 4. 说明
#### 4.1 日志头（第二个数据块，即第512-1024字节）存在部分字段（control_seq、largest_lwn）与主库不一致的情况，该现象原生的ADG也是如此，不会影响到数据一致性，REDO由CURRENT转ARCHIVE时，这两个值为0，可通过alter system dump logfile验证；
```
以下是ADG获取的日志
主库：
< #1 checksum: 0xfc6f, Control Seq=114212=0x1be24, descrip: "T 0001, S 0000003893, SCN 0x0000000002377531-0x00000000023775ff", NAB=388272=0x5ecb0, Next SCN: 0x00000000023775ff, Largest LWN: 4869 blocks
备库：
> #1 checksum: 0xdef5, Control Seq=114230=0x1be36, descrip: "T 0001, S 0000003893, SCN 0x0000000002377531-0x00000000023775ff", NAB=388272=0x5ecb0, Next SCN: 0x00000000023775ff, Largest LWN: 0 blocks
```
#### 4.2 不支持SSL连接

### 5. 使用步骤
#### 1. 主库启用归档（必配，不启用归档ADG功能失效）
```
SQL> shutdown immediate
Database closed.
Database dismounted.
ORACLE instance shut down.
SQL> startup mount
ORACLE instance started.

Total System Global Area 1.0100E+10 bytes
Fixed Size                 12170040 bytes
Variable Size            2248150216 bytes
Database Buffers         7818182656 bytes
Redo Buffers               21381120 bytes
Database mounted.
SQL> alter database archivelog;

Database altered.

SQL> alter database open;

Database altered.

SQL> select LOG_MODE from v$database; 

LOG_MODE
------------
ARCHIVELOG  <<<<
```
#### 2. 主库添加aella的TNS
```
su - oracle
cd $ORACLE_HOME/network/admin
vi tnsnames.ora
--添加如下内容，HOST按实际情况修改
aella=
 (DESCRIPTION =
   (ADDRESS = (PROTOCOL = TCP)(HOST = 192.168.1.142)(PORT = 9527))
   (CONNECT_DATA =
     (SERVER = DEDICATED)
     (SERVICE_NAME = aella)
   )
 )
```


#### 3. 获取密码文件，文件路径如下

方式一：<br/>

RAC:
```
srvctl config database -db <ORADB>
...
Password file: +DATA/<ORADB>/PASSWORD/pwd<ORADB>.284.1186076737   <<<
...
```

Single:
```
$ORACLE_HOME/dbs/orapw<ORACLE_SID>
```
将文件传输到 aella `datadir` (默认 $basedir/data) 中，并将文件名重命名为 orapw<DB_UNIQUE_NAME> 

***注：密码文件中的密码和 user$ 密码是不一样的，以密码文件的最准。***


方式二：仅oracle 10G<br/>

执行一下查询（建议使用sysdba查询）<br/>
```
select PASSWORD from sys.user$ where NAME = 'SYS';
```
将查询结果（长度16）写入 pwd<DB_UNIQUE_NAME> aella `datadir` (默认 $basedir/data) 中.<br/>

#### 4. oracle主库配置如下参数，10G不支持压缩（COMPRESSION）属性
***注：对于aella所在机器性能较差且主库日志量较大时，需配置NET_TIMEOUT，否则会中断***<br/>
***判断依据：如DLY延迟越来越大，则需要配置更大，一般配置原则，30（默认）->60->120->240等线性加大***<br/>

场景1：仅aella一个备节点
```
ALTER SYSTEM SET log_archive_config='DG_CONFIG=(oradb,aella)' SCOPE=BOTH SID='*';
ALTER SYSTEM SET log_archive_config='DG_CONFIG=(ORCL,aella)' SCOPE=BOTH SID='*';
--禁用压缩、同步
ALTER SYSTEM SET log_archive_dest_2='SERVICE=aella COMPRESSION=DISABLE LGWR  NET_TIMEOUT=60 SYNC   AFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--启用压缩、同步
ALTER SYSTEM SET log_archive_dest_2='SERVICE=aella COMPRESSION=ENABLE  LGWR  NET_TIMEOUT=60 SYNC   AFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--禁用压缩、异步
ALTER SYSTEM SET log_archive_dest_2='SERVICE=aella COMPRESSION=DISABLE LGWR NET_TIMEOUT=60 ASYNC NOAFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--启用压缩、异步
ALTER SYSTEM SET log_archive_dest_2='SERVICE=aella COMPRESSION=ENABLE  LGWR NET_TIMEOUT=60 ASYNC NOAFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
```

场景2：除aella以外还有其他备节点
```
ALTER SYSTEM SET log_archive_config='DG_CONFIG=(oradb,boston,aella)' SCOPE=BOTH SID='*';
--禁用压缩、同步
ALTER SYSTEM SET log_archive_dest_3='SERVICE=aella COMPRESSION=DISABLE LGWR  NET_TIMEOUT=60 SYNC   AFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--启用压缩、同步
ALTER SYSTEM SET log_archive_dest_3='SERVICE=aella COMPRESSION=ENABLE  LGWR  NET_TIMEOUT=60 SYNC   AFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--禁用压缩、异步
ALTER SYSTEM SET log_archive_dest_3='SERVICE=aella COMPRESSION=DISABLE LGWR NET_TIMEOUT=60 ASYNC NOAFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--启用压缩、异步
ALTER SYSTEM SET log_archive_dest_3='SERVICE=aella COMPRESSION=ENABLE  LGWR NET_TIMEOUT=60 ASYNC NOAFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
```

场景3：仅aella一个备节点，只读取归档
```
ALTER SYSTEM SET log_archive_config='DG_CONFIG=(oradb,aella)' SCOPE=BOTH SID='*';
--禁用压缩、同步
ALTER SYSTEM SET log_archive_dest_2='SERVICE=aella COMPRESSION=DISABLE ARCH  SYNC   AFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--启用压缩、同步
ALTER SYSTEM SET log_archive_dest_2='SERVICE=aella COMPRESSION=ENABLE  ARCH  SYNC   AFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--禁用压缩、异步
ALTER SYSTEM SET log_archive_dest_2='SERVICE=aella COMPRESSION=DISABLE ARCH ASYNC NOAFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--启用压缩、异步
ALTER SYSTEM SET log_archive_dest_2='SERVICE=aella COMPRESSION=ENABLE  ARCH ASYNC NOAFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
```

场景4：除aella以外还有其他备节点，只读取归档
```
ALTER SYSTEM SET log_archive_config='DG_CONFIG=(oradb,boston,aella)' SCOPE=BOTH SID='*';
--禁用压缩、同步
ALTER SYSTEM SET log_archive_dest_3='SERVICE=aella COMPRESSION=DISABLE ARCH  SYNC   AFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--启用压缩、同步
ALTER SYSTEM SET log_archive_dest_3='SERVICE=aella COMPRESSION=ENABLE  ARCH  SYNC   AFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--禁用压缩、异步
ALTER SYSTEM SET log_archive_dest_3='SERVICE=aella COMPRESSION=DISABLE ARCH ASYNC NOAFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
--启用压缩、异步
ALTER SYSTEM SET log_archive_dest_3='SERVICE=aella COMPRESSION=ENABLE  ARCH ASYNC NOAFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';
```

常规主库向备库发送日志：<br> 
VALID_FOR=(ONLINE_LOGFILES, PRIMARY_ROLE) （最常用，确保仅在主库角色下发送在线日志）

级联从库（Cascade Standby）：<br>
VALID_FOR=(ALL_LOGFILES, PRIMARY_ROLE) （级联从库既需要接收主库的在线日志，也需要将自身生成的备用日志转发给下一级从库）

***注：DB_UNIQUE_NAME仅支持aella, aella1, aella2, aella3, aella4, aella5, aella6, aella7, aella8, aella9，输入其他值会提示ORA-16047: DGID mismatch，且功能无法使用***

#### 5. 启动 LNS 进程
```
--查看进程状态
SELECT DEST_ID, STATUS, ERROR, SYNCHRONIZED FROM V$ARCHIVE_DEST_STATUS WHERE STATUS != 'INACTIVE';
--启动
ALTER SYSTEM SET log_archive_dest_state_2 = 'ENABLE' SID='*';
-- 10G
  ALTER SYSTEM ARCHIVE LOG CURRENT;
```
***注：RAC场景下，如启动时未添加 SID='\*'属性，Oracle仅启动节点1，需要停止LNS再启动***
#### 6. 停止 LNS 进程
```
ALTER SYSTEM SET log_archive_dest_state_2 = 'DEFER' SID='*';
ALTER SYSTEM SWITCH LOGFILE;
```
***注：如需启动，则需要等待进程停止（即下面的SQL查询无结果）后才能启动，如一直查询到进程信息，且等待一段时间后仍未退出，可考虑使用 kill -9 <CLIENT_PID>***

```
SQL> SELECT PROCESS, STATUS, CLIENT_PID, CLIENT_PROCESS, SEQUENCE#, BLOCK# FROM V$MANAGED_STANDBY WHERE PROCESS LIKE 'LNS%';

no rows selected

SQL> 

```

#### 7. 查看进程状态

```
10G
set linesize 200
SELECT DEST_ID, STATUS, ERROR, SYNCHRONIZED FROM V$ARCHIVE_DEST_STATUS WHERE STATUS != 'INACTIVE';

11G+
set linesize 200
SELECT DEST_ID, STATUS, ERROR, GAP_STATUS, SYNCHRONIZED FROM V$ARCHIVE_DEST_STATUS WHERE STATUS != 'INACTIVE';


```


### 6. 压测性能
#### 1.压测模型1
```
CREATE TABLE redo_stress_test (
    id NUMBER,
    create_date DATE,
    padding VARCHAR2(4000) -- 填充字段，用于快速撑大单条记录体积，增加日志量
);

CREATE OR REPLACE PROCEDURE proc_generate_redo (
    p_batch_size  IN NUMBER DEFAULT 10000,  -- 单次批量提交的记录数
    p_loop_count  IN NUMBER DEFAULT 100,    -- 循环次数
    p_padding_len IN NUMBER DEFAULT 1000    -- 填充字段的长度（字节）
) IS
    v_padding VARCHAR2(4000);
BEGIN
    -- 生成长度为 p_padding_len 的随机填充字符串
    v_padding := RPAD('X', p_padding_len, 'X');

    FOR i IN 1..p_loop_count LOOP
        -- 使用 /*+ APPEND */ 提示进行直接路径加载
        INSERT /*+ APPEND */ INTO redo_stress_test (id, create_date, padding)
        SELECT 
            rownum + (i - 1) * p_batch_size, 
            SYSDATE, 
            v_padding
        FROM dual
        CONNECT BY level <= p_batch_size;
        
        -- 批量提交，减少 log file sync 等待，提升吞吐量
        COMMIT;
    END LOOP;
    
    DBMS_OUTPUT.PUT_LINE('压测完成，共计插入 ' || (p_batch_size * p_loop_count) || ' 条记录。');
END;
/

SET SERVEROUTPUT ON;
EXEC proc_generate_redo(p_batch_size => 50000, p_loop_count => 200, p_padding_len => 2000);
```


| 数据库版本 | 测试模型 | 担任角色  | SYNC or ASYNC | CURRENT | FAL | 测试日志量 | 最高吞吐量 | 平均吞吐量  |
|:-------:|---------|---------|-------:|------|-----|-----|-----|-----|
| 12.2 | 压测模型1 | 备库 | ASYNC | Y  | N | 6.72GB | 182.91MB/s | 176.77MB/s |
| 12.2 | 压测模型1 | 备库 | ASYNC | Y  | N | 6.72GB | 182.91MB/s | 176.77MB/s |
| 12.2 | 压测模型1 | 备库 | ASYNC | N  | Y | 74.7GB | -MB/s | 323.22MB/s |

```
Oracle运行环境
容器：registry.cn-hangzhou.aliyuncs.com/baikai/oracle:12.2.0.1-ee
Aella运行环境：
处理器	11th Gen Intel(R) Core(TM) i7-1185G7 @ 3.00GHz   3.00 GHz
机带 RAM	16.0 GB (15.7 GB 可用)
存储	1.82 TB SSD WD_BLACK SN850X 2000GB

版本信息：
10 02 14:57:43.392  INFO aella[32120]: Aella Server:
10 02 14:57:43.392  INFO aella[32120]:  Version:         	1.2.3 oracle
10 02 14:57:43.392  INFO aella[32120]:  Rustc version:   	rustc 1.98.1 (48a229cea 2026-09-01)
10 02 14:57:43.392  INFO aella[32120]:  Cargo version:   	cargo 1.98.1 (797e8a9bc 2026-08-05)
10 02 14:57:43.392  INFO aella[32120]:  Git commit:      	a98a659e
10 02 14:57:43.392  INFO aella[32120]:  Built:           	release, Fri Oct 02 14:55:42 2026 +0800
10 02 14:57:43.392  INFO aella[32120]:  OS/Arch:         	windows/x86_64
10 02 14:57:43.392  INFO aella[32120]:  OS product name: 	Windows
10 02 14:57:43.392  INFO aella[32120]:  Features:        	default
```


#### 2. 压测模型2
```
create table t1 as select * from dba_objects;
insert into t1 select * from t1;
insert into t1 select * from t1;
insert into t1 select * from t1;
insert into t1 select * from t1;
insert into t1 select * from t1;
insert into t1 select * from t1;
insert into t1 select * from t1;
create table t2 as select * from t1;
```
| 数据库版本 | 测试模型  | 担任角色 | SYNC OR ASYNC | COMPRESSION | 测试日志量 | 最高吞吐量 | 平均吞吐量  |
|:-------:|---------|---------|-------:|:------:|-----|-----|-----|
| 12.2 | 压测模型2 | 备库 | ASYNC | - | -GB | - MB/s | -MB/s |
| 19.3 | 压测模型2 | 备库 | ASYNC | YES | -GB | 170.10 MB/s | - MB/s |


### 7. 日志打印
```
10 02 15:26:07.827  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4118527 SCN:408821340 10/02/26 15:26:05 DLY:2
10 02 15:26:07.829  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4120575 SCN:408821341 10/02/26 15:26:05 DLY:2
10 02 15:26:07.830  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4122623 SCN:408821343 10/02/26 15:26:05 DLY:2
10 02 15:26:07.832  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4124671 SCN:408821343 10/02/26 15:26:05 DLY:2
10 02 15:26:07.834  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4126719 SCN:408821345 10/02/26 15:26:05 DLY:2
10 02 15:26:07.836  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4128767 SCN:408821346 10/02/26 15:26:05 DLY:2
10 02 15:26:07.838  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4130815 SCN:408821346 10/02/26 15:26:05 DLY:2
10 02 15:26:07.840  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4132863 SCN:408821347 10/02/26 15:26:05 DLY:2
10 02 15:26:07.841  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4134911 SCN:408821348 10/02/26 15:26:05 DLY:2
10 02 15:26:07.843  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4136959 SCN:408821349 10/02/26 15:26:05 DLY:2
10 02 15:26:07.845  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4139007 SCN:408821350 10/02/26 15:26:05 DLY:2
10 02 15:26:07.847  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4141055 SCN:408821351 10/02/26 15:26:05 DLY:2
10 02 15:26:07.849  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4143103 SCN:408821351 10/02/26 15:26:05 DLY:2
10 02 15:26:07.850  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4145151 SCN:408821352 10/02/26 15:26:05 DLY:2
10 02 15:26:07.852  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4147199 SCN:408821353 10/02/26 15:26:05 DLY:2
10 02 15:26:07.854  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4149247 SCN:408821354 10/02/26 15:26:05 DLY:2
10 02 15:26:07.856  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4151295 SCN:408821355 10/02/26 15:26:05 DLY:2
10 02 15:26:07.858  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4153343 SCN:408821356 10/02/26 15:26:05 DLY:2
10 02 15:26:07.860  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4155391 SCN:408821356 10/02/26 15:26:05 DLY:2
10 02 15:26:07.862  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4157439 SCN:408821357 10/02/26 15:26:05 DLY:2
10 02 15:26:07.864  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4159487 SCN:408821359 10/02/26 15:26:05 DLY:2
10 02 15:26:07.867  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4161535 SCN:408821360 10/02/26 15:26:05 DLY:2
10 02 15:26:07.869  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4163583 SCN:408821361 10/02/26 15:26:05 DLY:2
10 02 15:26:07.870  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4165631 SCN:408821361 10/02/26 15:26:05 DLY:2
10 02 15:26:07.872  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4167679 SCN:408821362 10/02/26 15:26:05 DLY:2
10 02 15:26:07.874  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4169727 SCN:408821363 10/02/26 15:26:05 DLY:2
10 02 15:26:07.877  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:2048 BLK:4171775 SCN:408821364 10/02/26 15:26:05 DLY:2
10 02 15:26:07.878  INFO aella[8020]: SID:100 SEQ:1_1107 WBLK:717  BLK:4172492 SCN:408821364 10/02/26 15:26:05 DLY:2
10 02 15:26:07.878  INFO aella[8020]: SID:100 SEQ:1_1107 THE END
10 02 15:26:07.881  INFO aella[8020]: SID:100 SEQ:1_1107 FIXED REDO HEADER BLOCKS (Policy)
10 02 15:26:07.921  INFO aella[8020]: SID:100 SEQ:1_1107 CPID:138 ARC:0 WBLKS:4172492 BLKCT:4172492 SYN:0 CMP:1 SIZ:2136316416 ELAPSED:10.54s SPEED:193.22MB/s
10 02 15:26:07.921  INFO aella[8020]: SID:100 SEQ:1_1107 CPID:138 ARC:0 SYN:0 CMP:1 ELAPSED:10.54s NET:99.92% IO:0.00s DEC:16.12%
10 02 15:26:07.926  INFO aella[8020]: SID:100 SEQ:1_1108 BLKS:4194304 (Current)
10 02 15:26:07.935  INFO aella[8020]: SID:100 SEQ:1_1108 CPID:138 Open "C:\\Users\\BK-liao\\aella_project\\aella-ora-1.2.3-windows10-x86_64\\dbs\\2988062489_1_1108_1234797723.dbf"
10 02 15:26:07.937  INFO aella[8020]: SID:100 SEQ:1_1108 WBLK:1    BLK:1
10 02 15:26:07.943  INFO aella[8020]: SID:100 SEQ:1_1108 WBLK:2048 BLK:2049 SCN:408821368 10/02/26 15:26:05 DLY:2
10 02 15:26:07.948  INFO aella[8020]: SID:100 SEQ:1_1108 WBLK:2048 BLK:4097 SCN:408821368 10/02/26 15:26:05 DLY:2
10 02 15:26:07.953  INFO aella[8020]: SID:100 SEQ:1_1108 WBLK:2048 BLK:6145 SCN:408821370 10/02/26 15:26:05 DLY:2
10 02 15:26:07.957  INFO aella[8020]: SID:100 SEQ:1_1108 WBLK:2048 BLK:8193 SCN:408821371 10/02/26 15:26:05 DLY:2
10 02 15:26:07.962  INFO aella[8020]: SID:100 SEQ:1_1108 WBLK:2048 BLK:10241 SCN:408821371 10/02/26 15:26:05 DLY:2
10 02 15:26:07.966  INFO aella[8020]: SID:100 SEQ:1_1108 WBLK:2048 BLK:12289 SCN:408821372 10/02/26 15:26:05 DLY:2
10 02 15:26:07.970  INFO aella[8020]: SID:100 SEQ:1_1108 WBLK:2048 BLK:14337 SCN:408821372 10/02/26 15:26:05 DLY:2
10 02 15:26:07.976  INFO aella[8020]: SID:100 SEQ:1_1108 WBLK:2048 BLK:16385 SCN:408821373 10/02/26 15:26:05 DLY:2

```

```
$ grep MB/s aella.log
10 02 15:25:04.702  INFO aella[8020]: SID:100 SEQ:1_1104 CPID:138 ARC:0 WBLKS:1798622 BLKCT:1798622 SYN:0 CMP:1 SIZ:920894976 ELAPSED:3.36s SPEED:261.51MB/s
10 02 15:25:47.802  INFO aella[8020]: SID:100 SEQ:1_1105 CPID:138 ARC:0 WBLKS:4172493 BLKCT:4172493 SYN:0 CMP:1 SIZ:2136316928 ELAPSED:43.06s SPEED:47.32MB/s
10 02 15:25:57.326  INFO aella[8020]: SID:100 SEQ:1_1106 CPID:138 ARC:0 WBLKS:4172493 BLKCT:4172493 SYN:0 CMP:1 SIZ:2136316928 ELAPSED:9.50s SPEED:214.41MB/s
10 02 15:26:07.921  INFO aella[8020]: SID:100 SEQ:1_1107 CPID:138 ARC:0 WBLKS:4172492 BLKCT:4172492 SYN:0 CMP:1 SIZ:2136316416 ELAPSED:10.54s SPEED:193.22MB/s
10 02 15:26:19.037  INFO aella[8020]: SID:100 SEQ:1_1108 CPID:138 ARC:0 WBLKS:4172485 BLKCT:4172485 SYN:0 CMP:1 SIZ:2136312832 ELAPSED:11.08s SPEED:183.80MB/s
10 02 15:26:34.686  INFO aella[8020]: SID:100 SEQ:1_1109 CPID:138 ARC:0 WBLKS:4172492 BLKCT:4172492 SYN:0 CMP:1 SIZ:2136316416 ELAPSED:15.57s SPEED:130.85MB/s
10 02 15:26:49.399  INFO aella[8020]: SID:100 SEQ:1_1110 CPID:138 ARC:0 WBLKS:4172490 BLKCT:4172490 SYN:0 CMP:1 SIZ:2136315392 ELAPSED:14.67s SPEED:138.89MB/s
10 02 15:27:06.272  INFO aella[8020]: SID:100 SEQ:1_1111 CPID:138 ARC:0 WBLKS:4172479 BLKCT:4172479 SYN:0 CMP:1 SIZ:2136309760 ELAPSED:16.49s SPEED:123.58MB/s
10 02 15:27:21.115  INFO aella[8020]: SID:100 SEQ:1_1112 CPID:138 ARC:0 WBLKS:4172478 BLKCT:4172478 SYN:0 CMP:1 SIZ:2136309248 ELAPSED:14.72s SPEED:138.45MB/s
10 02 15:27:38.459  INFO aella[8020]: SID:100 SEQ:1_1113 CPID:138 ARC:0 WBLKS:4172481 BLKCT:4172481 SYN:0 CMP:1 SIZ:2136310784 ELAPSED:17.31s SPEED:117.72MB/s
10 02 15:27:55.386  INFO aella[8020]: SID:100 SEQ:1_1114 CPID:138 ARC:0 WBLKS:4172494 BLKCT:4172494 SYN:0 CMP:1 SIZ:2136317440 ELAPSED:16.84s SPEED:121.00MB/s
10 02 15:28:11.990  INFO aella[8020]: SID:100 SEQ:1_1115 CPID:138 ARC:0 WBLKS:4172487 BLKCT:4172487 SYN:0 CMP:1 SIZ:2136313856 ELAPSED:16.55s SPEED:123.07MB/s

```

```
10 03 08:48:20.664  INFO aella[23244]: SID:100 Begin FAL archive (dbid 2988062489 branch 1234797723 thread 1 sequence 1077-1121 (AUTO) aella->ORADB)
...
10 03 08:52:17.451  INFO aella[23244]: SID:104 Complete FAL archive (dbid 2988062489 branch 1234797723 thread 1 sequence 1077-1121 count 45 ORADB->aella)
10 03 08:52:17.451  INFO aella[23244]: SID:104 SIZ:80251119104 ELAPSED:236.79s SPEED:323.22MB/s


10 03 11:55:00.365  INFO aella[34680]: SID:104 SEQ:1_1119 WBLK:2048 BLK:4171776 SCN:408841200 10/02/26 15:29:22 DLY:73538
10 03 11:55:00.367  INFO aella[34680]: SID:104 SEQ:1_1119 WBLK:715  BLK:4172491 SCN:408841200 10/02/26 15:29:22 DLY:73538
10 03 11:55:00.367  INFO aella[34680]: SID:104 SEQ:1_1119 THE END
10 03 11:55:00.381  INFO aella[34680]: SID:101 SEQ:1_1125 WBLK:1    BLK:198  SCN:409001777 10/03/26 11:55:00 DLY:0
10 03 11:55:00.409  INFO aella[34680]: SID:104 CPID:130 ARC:1 SEQ:1_1119 SET READONLY ON CLOSE (Policy)
10 03 11:55:00.410  INFO aella[34680]: SID:104 SEQ:1_1119 CPID:130 ARC:1 WBLKS:4172491 BLKCT:4172491 SYN:0 CMP:1 SIZ:2136315904 ELAPSED:12.23s SPEED:166.57MB/s
10 03 11:55:00.410  INFO aella[34680]: SID:104 SEQ:1_1119 CPID:130 ARC:1 SYN:0 CMP:1 ELAPSED:12.23s NET:99.62% IO:0.00s DEC:15.36%
10 03 11:55:00.410  INFO aella[34680]: SID:104 Complete FAL archive (dbid 2988062489 branch 1234797723 thread 1 sequence 1110-1124 count 15 ORADB->aella)
10 03 11:55:00.410  INFO aella[34680]: SID:104 THRD:1 SIZ:22540656640 ELAPSED:56.72s SPEED:378.98MB/s

```


### 8. 参数说明

#### 软件参数配置

Aella 的配置文件是 aella.toml
```
[aella]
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
# Name          : basedir
# Datatype      : File name
# Scope         : Global
# Dynamic       : No
# Description   : The path to the Aella Server installation base directory.
# Default value : None
# Mandatory     : No
#-----------------------------------------------------------------------------
# basedir = "./"

#-----------------------------------------------------------------------------
# Name          : datadir
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : The path to the Aella server data directory
# Default value : ${basedir}/data
# Mandatory     : No
#-----------------------------------------------------------------------------
# datadir = "./dbs"


#-----------------------------------------------------------------------------
# Name          : standby_archive_dest
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : standby archive dest
# Valid values  : Path
# Default value : "${basedir}/dbs"
# Mandatory     : No
#-----------------------------------------------------------------------------
# standby_archive_dest = "./dbs"

#-----------------------------------------------------------------------------
# Name          : log_archive_format
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : log archive format
#                 The following variables can be used in the format:
#                 - %n database name, It is unfriendly
#                 - %s log sequence number
#                 - %S log sequence number, zero filled
#                 - %t thread number
#                 - %T thread number, zero filled
#                 - %a activation ID
#                 - %d database ID
#                 - %r resetlogs ID that ensures unique names are constructed for the archived log files across multiple incarnations of the database
# Valid values  : Any string that resolves to a valid filename
# Default value : %t_%s_%r.dbf
# Mandatory     : No
#-----------------------------------------------------------------------------
log_archive_format = "%d_%t_%s_%r.dbf"

#-----------------------------------------------------------------------------
# Name          : db_unique_names
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : database unique names
#                 Maximum allow 10 primary databases to logon
# Valid values  : aella, aella1, aella2, aella3, aella4, aella5, aella6, aella7, aella8, aella9
# Default value : None
# Mandatory     : No
#-----------------------------------------------------------------------------
# db_unique_names = [
#     "aella",
#     "aella1",
#     "aella2",
#     "aella3",
#     "aella4",
#     "aella5",
#     "aella6",
#     "aella7",
#     "aella8",
#     "aella9",
# ]

#-----------------------------------------------------------------------------
# Name          : ip_rule_limits
# Datatype      : String
# Scope         : Global
# Dynamic       : No
# Description   : Limits client access to aella server
# Valid values  : %, 0.0.0.0/24, 0.0.0.0/16, 0.0.0.0, ...
# Default value : %
# Mandatory     : No
#-----------------------------------------------------------------------------
ip_rule_limits = ["%"]


[inst.aella]
#-----------------------------------------------------------------------------
# Name          : lsq
# Datatype      : Integer
# Scope         : Global
# Dynamic       : No
# Description   : Low seqeuence of thread for Gap tasks
# Valid values  : 4294967295
# Default value : 0
# Mandatory     : No
#-----------------------------------------------------------------------------
# lsq = { "thrd1" = 300, "thrd2" = 300 }
lsq = { "thrd1" = 200 }

#-----------------------------------------------------------------------------
# Name          : hsq
# Datatype      : Integer
# Scope         : Global
# Dynamic       : No
# Description   : High seqeuence of thread for Gap tasks
# Valid values  : 4294967295
# Default value : 0
# Mandatory     : No
#-----------------------------------------------------------------------------
# hsq = { "thrd1" = 310, "thrd2" = 300 }


```
```
GAP参数说明：
主库的日志列表如：1000-2000(CURRENT)，且为LGWR属性时
1. 当 lsq=800, hsq=1200 时，aella会拉取日志 1000-1200
2. 当 lsq=1000, hsq=1200 时，aella会拉取日志 1000-1200
3. 当 lsq=800, hsq=900 时，aella拉取日志 2000
4. 当 lsq=800, hsq=默认 时，aella会拉取日志 1000-2000
```

### 9. 里程碑
1. 日志获取 √<br>
2. 用户权限管理 √<br>
3. 支持通过sql查询aella的状态<br>
4. 兼容21C、23<br>

### 10. 其他
#### 10.1 无测试环境，暂不考虑 oracle12.2 _big_scn_test_mode=4, SCN为8bit的情况，正常情况下是6bit

```
strings oracle | grep big_scn
_big_scn_test_mode
Raising initial SCN from 0x%016llx to 0x0000ffffffff1fff due to _big_scn_test_mode = %d
Raising initial SCN from 0x%016llx to 0x0002000000000000 due to _big_scn_test_mode = 4
```
#### 10.2 在Oracle10.2的环境下，极容易出现ora-600的情况
ALTER SYSTEM SET log_archive_config='DG_CONFIG=(ORCL,aella)' SCOPE=BOTH SID='*';
ALTER SYSTEM SET log_archive_dest_2='SERVICE=aella   SYNC   AFFIRM VALID_FOR=(ONLINE_LOGFILES,PRIMARY_ROLE) DB_UNIQUE_NAME=aella' SCOPE=BOTH SID='*';

ORA-00600: internal error code, arguments: [kcrrnsfwa.15], [4294967200], [512], [], [], [], [], []



#### 10.3 主库 alert.log日志报错 ORA-16055
```
ORA-16055: FAL request rejected
ARCH: FAL archive failed. Archiver continuing
```
和备库出现不拉取日志时，
执行  ALTER SYSTEM ARCHIVE LOG CURRENT;

#### 10.4 所有测试均在 block_size=512 字节中测试，其他块大小未测试。
#### 10.5 断点续传功能仅支持 文件维度，不支持块的维度。

#### 10.6 机器性能差，导致连接中断，获取日志失败，oracle alert日志提示 ORA-12609

```
日志提示recv EOF packet，且oracle alert日志提示 ORA-12609

10 02 15:15:30.472  INFO  33208 aella::orad::parser:648  : SID:101 Connected to Aella Server Debug 1.2.3 - 64bit Production
10 02 15:15:30.473  INFO  33208 aella::orad::parser:649  : SID:101 Connection from 192.168.2.31:63936 oracle@2b80cf0f698e (TNS V1-V3)
10 02 15:15:30.475  INFO  33208 aella::orad::parser:1915 : SID:101 SEQ:1_1099 BLKS:4194304 (Current)
10 02 15:15:30.478  INFO  33208 aella::orad::lgwr:756    : SID:101 SEQ:1_1099 CPID:138 Open "C:\\Users\\BK-liao\\aella_project\\dbs\\2988062489_1_1099_1234797723.dbf"
10 02 15:15:30.479  INFO  12188 aella::orad::lgwr:1117   : SID:101 SEQ:1_1099 WBLK:1    BLK:1    
10 02 15:15:30.519  INFO  33208 aella::orad::lgwr:1117   : SID:101 SEQ:1_1099 WBLK:2048 BLK:2049 SCN:408802735 10/02/26 14:59:28 DLY:962
...
10 02 15:17:59.161  INFO  29944 aella::orad::lgwr:1117   : SID:102 SEQ:1_1100 WBLK:2048 BLK:1050624 SCN:408807774 10/02/26 15:17:06 DLY:53
10 02 15:17:59.181  INFO  33208 aella::orad::lgwr:1117   : SID:103 SEQ:1_1101 WBLK:2048 BLK:704512 SCN:408809171 10/02/26 15:17:21 DLY:38
10 02 15:17:59.203  INFO  33864 aella::orad::lgwr:1117   : SID:101 SEQ:1_1099 WBLK:2048 BLK:3850239 SCN:408807234 10/02/26 15:16:53 DLY:66
10 02 15:17:59.218  INFO  29944 aella::orad::lgwr:1117   : SID:102 SEQ:1_1100 WBLK:2048 BLK:1052672 SCN:408807774 10/02/26 15:17:06 DLY:53
10 02 15:17:59.232  INFO  33208 aella::orad::lgwr:1117   : SID:103 SEQ:1_1101 WBLK:2048 BLK:706560 SCN:408809173 10/02/26 15:17:21 DLY:38
10 02 15:17:59.253  INFO  33864 aella::orad::lgwr:1117   : SID:101 SEQ:1_1099 WBLK:2048 BLK:3852287 SCN:408807235 10/02/26 15:16:53 DLY:66
10 02 15:17:59.253  INFO  12188 aella::orad:412          : SID:101 recv EOF packet
10 02 15:17:59.254  INFO  12188 aella::orad:437          : SID:101 reader exit.
10 02 15:17:59.254  INFO  33864 aella::orad:542          : SID:101 writer exit.
```
则需要调整 NET_TIMEOUT=60或者更大

#### 10.7 不支持32bit Oracle数据库

#### 10.8 Oracle instantclient support information
Oracle instantclient

Non-Support: 
Instant Client for Microsoft Windows(32-bit)
Instant Client for Linux x86

Support:
Instant Client for macOS(Intel x86)
Instant Client for Microsoft Windows(x64)
Instant Client for Linux x86-64


