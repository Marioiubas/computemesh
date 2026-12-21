#!/bin/sh
set -eu
H=e4a7c96a4b9391d2a5e4ded294b9ef702e910cd9
cd /work && git clone -q https://github.com/Marioiubas/computemesh src && cd src && git checkout -q $H
t=$(uname -m)-unknown-linux-gnu
sh scripts/build-release.sh $t /out
echo "cc: $(cc --version | head -1)"; ldd --version | head -1
