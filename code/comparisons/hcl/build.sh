#!/bin/bash
set -euo pipefail

cd hcl
rm -rf build
mkdir build
cd build
cmake .. -DHCL_ENABLE_RPCLIB=true
make
sudo make install

exit 0
