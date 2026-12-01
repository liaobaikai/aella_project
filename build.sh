export BUILD_TIME=`date '+%Y-%m-%d %H:%M:%S'`
export HEAD_VERSION=`git rev-parse HEAD`
cargo build --release
# strip target/release/aella
