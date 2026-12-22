#!/bin/sh
set -eu
H=95f7339c7f9099fa372057793c5578b85b93ba39
cd /work && git clone -q https://github.com/Marioiubas/computemesh src && cd src && git checkout -q $H
t=$(uname -m)-unknown-linux-gnu
sh scripts/build-release.sh $t /out
echo "cc: $(cc --version | head -1)"; ldd --version | head -1
