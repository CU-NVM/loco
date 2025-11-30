#!/bin/bash
set -euo pipefail

cd rpclib-2.3.0
rm -rf build
mkdir build
cd build
cmake ..
make -j
sudo make install

exit 0
