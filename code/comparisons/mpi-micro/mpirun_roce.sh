#!/bin/bash

set -euo pipefail

export LD_LIBRARY_PATH=/usr/local/lib
export PMIX_MCA_pcompress_base_silence_warning=1
mpirun --mca pml ucx -x UCX_NET_DEVICES=mlx5_2:1 --hostfile ~/mpi-hosts.txt "$@"

