#!/bin/bash

set -euo pipefail

cd ./sherman
cmake . -B ./build
make -C ./build -j

exit 0
