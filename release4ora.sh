#!/bin/bash


CONFIG_FILE=Cargo.toml

# 1, Create Current Version directory
name=$(egrep 'name\s*=\s*' $CONFIG_FILE | head -1 | sed -e 's/name[[:space:]]*=[[:space:]]*//' -e 's/"//g')
version=$(egrep 'version\s*=\s*' $CONFIG_FILE | head -1 | sed -e 's/version[[:space:]]*=[[:space:]]*//' -e 's/"//g')
name=${name:-aella}

case `uname` in
    Linux) 
        os_info=$(rpm -qa | grep -E 'kernel-headers|kernel-default' | sed -E 's/^kernel-[^-]+-//; s/([0-9]+\.[0-9]+\.[0-9]+)[-\.][0-9.]*/\1./') 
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
release_dir="${name}-ora-${version}-${os_info}"
echo $release_dir

mkdir -p $release_dir
mkdir -p $release_dir/bin
mkdir -p $release_dir/var
mkdir -p $release_dir/conf
mkdir -p $release_dir/logs
mkdir -p $release_dir/data


sh build.sh
cp target/release/aella $release_dir/bin
cp startup.sh $release_dir/bin
cp check.sh $release_dir/bin
cp shutdown_force.sh $release_dir/bin
# cp shutdown.sh $release_dir/bin
cp aella4ora.toml $release_dir/conf/aella.toml
cp release_log4rs4ora.toml $release_dir/conf/log4rs.toml
cp oracle_common/README.md $release_dir/
cp LICENSE $release_dir/
chmod u+x $release_dir/bin/*
mkdir -p $release_dir/dbs

tar -zcvf ${release_dir}.tar.gz $release_dir

echo "release completed. release_dir=$release_dir, release_file=${release_dir}.tar.gz"