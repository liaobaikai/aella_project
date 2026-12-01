#!/bin/bash


CONFIG_FILE=Cargo.toml

# 1, Create Current Version directory
name=$(egrep 'name\s*=\s*' $CONFIG_FILE | head -1 | sed -e 's/name[[:space:]]*=[[:space:]]*//' -e 's/"//g')
version=$(egrep 'version\s*=\s*' $CONFIG_FILE | head -1 | sed -e 's/version[[:space:]]*=[[:space:]]*//' -e 's/"//g')
name=${name:-aella}

case `uname` in
    Linux) 
        os_info=$(uname -r | awk -F. '{print $(NF-2)"."$(NF-1)"."$NF}') 
        case $os_info in
                *linuxkit) 
                        eval $(grep 'VERSION='  /etc/os-release)
                        os_info=$(echo $VERSION | sed -e 's/(//' -e 's/)//' -e 's/\.//' -e 's/[[:space:]]//')
                        eval $(grep "^ID=" /etc/os-release)
                        os_info="${ID}_$os_info"
                ;;
        esac
    ;;
    Darwin) 
        # (mysql-9.4.0-macos15-x86_64.tar.gz)
        product_name=$(sw_vers | grep ProductName | awk '{print $NF}' | tr 'A-Z' 'a-z')
        product_version=$(sw_vers | grep ProductVersion | awk '{print int($2)}')
        os_info="${product_name}${product_version}-$(uname -m)"
    ;;
esac
release_dir="${name}-${version}-${os_info}"
echo $release_dir

mkdir -p $release_dir
mkdir -p $release_dir/bin
mkdir -p $release_dir/var
mkdir -p $release_dir/conf
mkdir -p $release_dir/logs
mkdir -p $release_dir/data


#### generated ssl cert
mkdir -p ./aella/ssl
mkdir -p ./aella/key

openssl genrsa -out ./aella/ssl/server-key.pem 2048 
openssl req -new -key ./aella/ssl/server-key.pem -out ./aella/ssl/server-csr.pem -subj "/C=CN"
openssl genrsa -out ./aella/ssl/ca-key.pem 2048
openssl req -new -x509 -nodes -days 365 -key ./aella/ssl/ca-key.pem -out ./aella/ssl/ca.pem -subj "/C=CN"
openssl x509 -req -in ./aella/ssl/server-csr.pem -CA ./aella/ssl/ca.pem -CAkey ./aella/ssl/ca-key.pem -CAcreateserial -out ./aella/ssl/server-cert.pem -days 365

ssl_version=$(openssl x509 -in  ./aella/ssl/server-cert.pem -noout -text | grep "Version" | awk '{print $2}')
if [ "$ssl_version" != "3" ]; then
    echo "UnsupportedCertVersion: invalid peer certificate: $ssl_version, Expected Version: 3 (0x2)"
    echo "Upgrade your openssl to \`openssl-3.6\`"
    exit 1
fi

# tar -zxf openssl-3.6.0.tar.gz 
# cd openssl-3.6.0/
# ./config 
# ./config  shared enable-ssl3 enable-ssl3-method enable-mdc2 enable-md2
# make
# make install
# cd /usr/lib64/ && unlink libssl.so.3 && ln -s /usr/local/lib/libssl.so.3 .
# cd /usr/lib64/ && unlink libcrypto.so.3 && ln -s /usr/local/lib/libcrypto.so.3 .

openssl genpkey -algorithm RSA \
       -pkeyopt rsa_keygen_bits:2048 \
       -pkeyopt rsa_keygen_pubexp:65537 | \
     openssl pkcs8 -topk8 -nocrypt -outform der > ./aella/key/rsa-2048-private-key.pk8


sh build.sh
cp target/release/aella $release_dir/bin
cp startup.sh $release_dir/bin
cp check.sh $release_dir/bin
cp shutdown.sh $release_dir/bin
cp aella.toml $release_dir/conf
cp release_log4rs.toml $release_dir/conf/log4rs.toml
cp readme.md $release_dir/
cp LICENSE $release_dir/
chmod u+x $release_dir/bin/*

tar -zcvf ${release_dir}.tar.gz $release_dir

echo "release completed. release_dir=$release_dir, release_file=${release_dir}.tar.gz"
