yum -y install make automake libtool pkgconfig libaio-devel
yum -y install mysql-devel

tar -zxf sysbench-1.0.20.tar.gz 
./autogen.sh
./configure
make -j && make install


docker run -dit --name ma_test_oltp_legacy_4cols -p 44009:3306  -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39
docker exec -it ma_test_oltp_legacy_4cols bash 
cat >> /etc/mysql/mariadb.conf.d/05-skipcache.cnf<<EOF
log_bin=/var/lib/mysql/mysql-bin
server_id=3534567890
max_binlog_size=500M
binlog_format='row'
EOF
exit
docker run -dit --name ma_slave_oltp_legacy_4cols -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39




docker run -dit --name ma_test_oltp_legacy_5cols -p 44008:3306  -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39
cat >> /etc/mysql/mariadb.conf.d/05-skipcache.cnf<<EOF
log_bin=/var/lib/mysql/mysql-bin
server_id=3534567890
max_binlog_size=500M
binlog_format='row'
EOF
exit

docker run -dit --name ma_slave_oltp_legacy_5cols -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39



docker run -dit --name ma_test_oltp_legacy_10cols -p 44010:3306  -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39
docker run -dit --name ma_slave_oltp_legacy_10cols -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39


docker exec -it ma_test_oltp_legacy_10cols bash 
cat >> /etc/mysql/mariadb.conf.d/05-skipcache.cnf<<EOF
log_bin=/var/lib/mysql/mysql-bin
server_id=3534567890
max_binlog_size=500M
binlog_format='row'
EOF
exit
docker restart ma_test_oltp_legacy_10cols 
docker exec -it ma_test_oltp_legacy_10cols bash 
mysql -uroot -p123456
create database sbtest;

docker rm -f ma_test_oltp_legacy_10cols ma_slave_oltp_legacy_10cols

docker run -dit --name ma_test_oltp_legacy_30cols -p 44011:3306  -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39
docker run -dit --name ma_slave_oltp_legacy_30cols -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39


docker rm -f ma_test_oltp_legacy_30cols ma_slave_oltp_legacy_30cols

docker run -dit --name ma_test_oltp_legacy_100cols -p 44012:3306  -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39
docker exec -it ma_test_oltp_legacy_100cols bash 
cat >> /etc/mysql/mariadb.conf.d/05-skipcache.cnf<<EOF
log_bin=/var/lib/mysql/mysql-bin
server_id=3534567890
max_binlog_size=500M
binlog_format='row'
EOF
exit
docker restart ma_test_oltp_legacy_100cols 
docker exec -it ma_test_oltp_legacy_100cols bash 
mysql -uroot -p123456
create database sbtest;


docker run -dit --name ma_slave_oltp_legacy_100cols -e MYSQL_ROOT_PASSWORD=123456 mariadb:10.3.39
