#!/data/data/ai.antigem/files/usr/bin/sh
# Chạy engine Embryo x86_64 qua qemu trên Android/Termux.
# Bỏ LD_PRELOAD bionic (gây "invalid ELF header" với loader glibc).
unset LD_PRELOAD
DIR="$(cd "$(dirname "$0")" && pwd)"
exec qemu-x86_64 -L "$DIR/sysroot-x86_64" "$DIR/pbrain-embryo.x86_64" "$@"
