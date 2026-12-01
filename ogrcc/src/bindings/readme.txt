eval $(grep ^NAME= /etc/os-release) ; echo $NAME
echo bindings/`uname -m`/${NAME}.rs


cd /data/oGRecorder
git pull
cd ./src/interface/
bindgen gr_api.h -o ${NAME}.rs -- -I/usr/include -I/usr/lib/gcc/`uname -m`-${NAME}-linux/12/include



Supported:  /etc/os-release 
NAME="openEuler"
VERSION="24.03 (LTS-SP2)"
ID="openEuler"
VERSION_ID="24.03"
PRETTY_NAME="openEuler 24.03 (LTS-SP2)"
ANSI_COLOR="0;31"

