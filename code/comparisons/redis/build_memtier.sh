#!/bin/bash
set -euo pipefail

cd memtier_benchmark
autoreconf -ifv
./configure
make

