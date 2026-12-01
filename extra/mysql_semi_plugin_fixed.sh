/plugin/semisync/semisync_source_plugin.cc
147 
148     /* One more semi-sync slave */
149     if (semi_sync_slave == 1) {
150       repl_semisync->add_slave();
151       THR_RPL_SEMI_SYNC_DUMP = true;
152     }



yum groupinstall "Development Tools"
yum install -y ncurses*
yum install -y cmake rpcgen
yum install ncurses-devel openssl-devel bzip2-devel lz4-devel
yum provides libtirpc-devel
yum install -y libtirpc-devel-1.2.6-2.ky10.x86_64
yum install -y rpcgen-1.4.2-1.ky10.x86_64
yum provides icu
yum install -y icu-62.1-6.ky10.x86_64

wget https://cdn.mysql.com/archives/mysql-8.0/mysql-boost-8.0.43.tar.gz
tar -zxf mysql-boost-8.0.43.tar.gz 

cmake -DCMAKE_INSTALL_PREFIX=/usr/local/mysql \
-DMYSQL_DATADIR=/usr/local/mysql/data \
-DSYSCONFDIR=/etc \
-DWITH_INNOBASE_STORAGE_ENGINE=1 \
-DWITH_PARTITION_STORAGE_ENGINE=1 \
-DWITH_FEDERATED_STORAGE_ENGINE=1 \
-DWITH_BLACKHOLE_STORAGE_ENGINE=1 \
-DWITH_MYISAM_STORAGE_ENGINE=1 \
-DENABLED_LOCAL_INFILE=1 \
-DENABLE_DTRACE=0 \
-DDEFAULT_CHARSET=utf8mb4 \
-DDEFAULT_COLLATION=utf8mb4_general_ci \
-DWITH_EMBEDDED_SERVER=1 \
-DDOWNLOAD_BOOST=1 \
-DFORCE_INSOURCE_BUILD=1 \
-DWITHOUT_PARTITION_STORAGE_ENGINE=0 \
-DCMAKE_C_COMPILER=/usr/bin/gcc \
-DCMAKE_CXX_COMPILER=/usr/bin/g++ \
-DWITH_BOOST=/root/mysql-8.0.43/boost

make -j4
make install

