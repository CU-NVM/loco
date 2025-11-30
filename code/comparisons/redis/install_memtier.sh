#!/bin/bash
set -euo pipefail

wget -O memtier.deb https://github.com/RedisLabs/memtier_benchmark/releases/download/2.1.3/memtier-benchmark_2.1.3.jammy_amd64.deb 
sudo dpkg -i memtier.deb
