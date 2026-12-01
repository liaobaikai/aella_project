
`git rev-parse HEAD`


## grserver服务端问题：

### 1. 资源自动释放问题

```
!!!!! vfs mount后，当客户端异常断开时，服务端的文件句柄未自动销毁

[omm@56ef43121999 123]$ lsof -p 1011
COMMAND   PID USER  FD      TYPE  DEVICE SIZE/OFF  NODE NAME
grserver 1011  omm cwd       DIR    0,58     4096 74568 /home/omm
grserver 1011  omm rtd       DIR    0,58     4096 75588 /
grserver 1011  omm txt       REG    0,58 26587808  8461 /data/omm/bin/grserver
grserver 1011  omm mem       CHR     1,5              9 /dev/zero
grserver 1011  omm mem       REG    0,58  1891664  1575 /usr/lib64/libc.so.6
grserver 1011  omm mem       REG    0,58   149624  1697 /usr/lib64/liblz4.so.1.9.4
grserver 1011  omm mem       REG    0,58   199776  1542 /usr/lib64/ld-linux-x86-64.so.2
grserver 1011  omm   0u      CHR   136,2      0t0     5 /dev/pts/2
grserver 1011  omm   1u      CHR   136,2      0t0     5 /dev/pts/2
grserver 1011  omm   2u      CHR   136,2      0t0     5 /dev/pts/2
grserver 1011  omm   3u      CHR     1,5      0t0     9 /dev/zero
grserver 1011  omm   4u      REG    0,58 55031397  8515 /data/omm/test/log/run/grinstance.rlog
grserver 1011  omm   5u      REG    0,58 66095674  8517 /data/omm/test/log/debug/grinstance.dlog
grserver 1011  omm   6uW     REG    0,58        0  8520 /data/omm/test/gr.lck
grserver 1011  omm   7u  a_inode    0,14        0  2062 [eventpoll]
grserver 1011  omm   8u  a_inode    0,14        0  2062 [eventpoll]
grserver 1011  omm   9u     IPv4 7453111      0t0   TCP *:19225 (LISTEN)
grserver 1011  omm  10u  a_inode    0,14        0  2062 [eventpoll:9]
grserver 1011  omm  12u      REG    0,58  6578414  9587 /data/omm/test/log/audit/grinstance.aud
grserver 1011  omm  13r      DIR    0,58     4096 11725 /data/omm/data/123    <<<<<< 客户端异常断开后，服务端未回收资源
grserver 1011  omm  14r      DIR    0,58     4096 11725 /data/omm/data/123    <<<<<< 客户端异常断开后，服务端未回收资源
grserver 1011  omm  15r      DIR    0,58     4096 11725 /data/omm/data/123    <<<<<< 客户端异常断开后，服务端未回收资源
[omm@56ef43121999 123]$ 

```

### 2. vfs路径为uuid时候，判断文件时会报错：不支持长路径 /67e55044-10b1-426f-9247-bb680e5fe0c9/123456_oGRecorder-Server.tar.gz_032720962197
```
gr_file_exist: failed to build full path.

```

### 3. 缺少接口
#### 3.1 【基础信息输出】查询主节点的ip，只有查询对应的主节点id
#### 3.2 【基础信息输出】查询集群服务端版本，目前看只有查询lib的版本
#### 3.3 【资源回收功能】无删除目录
#### 3.4 【基础功能】无检查目录是否存在
#### 3.5 【基础功能】不在白名单范围内的IP，连不上直接返回`2406: GR server is down`，排错难度增加



### 4. 当存储被打满后，写入接口仍无法自动恢复
```
存储打满
UTC+0 2026-02-12 09:36:32.718|GR|16550|ERROR>Failed to write file, total_size:0, remaining:129633, offset:199607981. [gr_api_impl.c:461]
UTC+0 2026-02-12 09:37:02.725|GR|16550|ERROR>Failed to write file, total_size:0, remaining:129633, offset:199607981. [gr_api_impl.c:461]
UTC+0 2026-02-12 09:37:32.729|GR|16550|ERROR>Failed to write file, total_size:0, remaining:129633, offset:199607981. [gr_api_impl.c:461]
UTC+0 2026-02-12 09:38:02.735|GR|16550|ERROR>Failed to write file, total_size:0, remaining:129633, offset:199607981. [gr_api_impl.c:461]
UTC+0 2026-02-12 09:38:32.861|GR|16550|ERROR>Failed to write file, total_size:0, remaining:129633, offset:199607981. [gr_api_impl.c:461]


存储空间恢复
UTC+0 2026-02-12 09:39:02.868|GR|16550|ERROR>Failed to write file, total_size:0, remaining:129633, offset:199607981. [gr_api_impl.c:461]

```
临时解决办法：重连
OGR机制：使用了链式校验，存储打满后，扩容后，需打开一个新文件写