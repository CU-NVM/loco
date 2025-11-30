#!/usr/bin/python3

#
#
# (c) 2025 Regents of the University of Colorado
#
#

import sys
import os
import shutil as sh
import netifaces # not standard, but installed on Ubuntu by default

BASE_PORTNO = 7000
COMMON_CONF_REL = "./common.conf"
COMMON_CONF = os.path.realpath(COMMON_CONF_REL)
BIND_IF = "enp65s0f0np0" # we also bind to loopback

def get_if_ipv4(if_name):
    addrs = netifaces.ifaddresses(if_name)
    for a in addrs.values():
        if not '.' in a[0]["addr"]: continue
        return a[0]["addr"]
    raise RuntimeError(f"Could not find ipv4 addr for '{if_name}' interface")

def gen_conf(path, thr_id):
    os.mkdir(path)

    sockpath = os.path.join(path, "redis.sock")
    logpath = os.path.join(path, "redis.log")
    clcpath = os.path.join(path, "cluster.conf")
    portno = BASE_PORTNO + thr_id
    bind_addr = get_if_ipv4(BIND_IF)

    template = '\n'.join([
        f"include {COMMON_CONF}",
        f"bind {bind_addr} 127.0.0.1",
        f"port {portno}",
        f"logfile {logpath}",
        f"cluster-config-file {clcpath}"
    ])

    outpath = os.path.join(path, "redis.conf")
    with open(outpath, 'w') as fd:
        fd.write(template)
        fd.write('\n')

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: {sys.argv[0]} <cluster config dir> <thread count>")
        sys.exit(1)

    config_dir = os.path.realpath(sys.argv[1])
    if os.path.exists(config_dir):
        sh.rmtree(config_dir)
    os.mkdir(config_dir)

    num_thr = int(sys.argv[2]) 
    for thr_id in range(num_thr):
        path = os.path.join(config_dir, str(thr_id))
        gen_conf(path, thr_id)

    sys.exit(0)
