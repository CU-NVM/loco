#!/bin/bash

set -euo pipefail
set -x

BASE_FLAGS="--enable-prte-prefix-by-default"
DEBUG_FLAGS="--enable-debug"

if [[ "$1" = "debug" ]]; then
    CONF_FLAGS="${BASE_FLAGS} ${DEBUG_FLAGS}"
elif [[ "$1" = "release" ]]; then
    CONF_FLAGS="${BASE_FLAGS}"
else
    printf "Unknown build type '%s'" "$1"
    exit 1
fi

OMPI_NAME="openmpi-5.0.5"

tar xvzf "${OMPI_NAME}.tar.gz"
cd $OMPI_NAME

./configure $CONF_FLAGS
sudo make install
exit 0
