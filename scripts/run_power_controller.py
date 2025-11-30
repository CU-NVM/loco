#!/usr/bin/python
#
#
# (c) 2025 Regents of the University of Colorado
#
#

import sys
import os
import cloudlab_sync
import fabric as ssh

def usage_and_exit(code):
    print(f"Usage: {sys.argv[0]} <node manifest> <controller period> <plant period> <local data dir> [<max node>]")
    sys.exit(code)

MAX_CTL_PERIOD = 1000000000 # 1 s
MIN_CTL_PERIOD = 10000 # 10 us
MAX_POW_PERIOD = 1000000000 # 1 s
MIN_POW_PERIOD = 1000 # 1 us

if __name__ == "__main__":
    # get args
    if (len(sys.argv) < 5 or len(sys.argv) > 6):
        usage_and_exit(1)

    manifest_path = sys.argv[1]
    if not os.path.exists(manifest_path):
        print(f"Could not open manifest at \"{manifest_path}\"")
        usage_and_exit(1)

    ctl_period = int(sys.argv[2])
    if (ctl_period < MIN_CTL_PERIOD or ctl_period > MAX_CTL_PERIOD):
        print(f"Controller period must be in the range [{MIN_CTL_PERIOD}, {MAX_CTL_PERIOD}] (ns)")
        usage_and_exit(1)

    pow_period = int(sys.argv[3])
    if (pow_period < MIN_POW_PERIOD or pow_period > MAX_POW_PERIOD):
        print(f"Plant period must be in the range [{MIN_POW_PERIOD}, {MAX_POW_PERIOD}] (ns)")
        usage_and_exit(1)

    local_data_path = sys.argv[4]
    if not os.path.isdir(local_data_path):
        print(f"Path \"{local_data_path}\" does not exist or is not a directory")
        usage_and_exit(1)
    
    max_node = None
    if len(sys.argv) == 6:
        max_node = int(sys.argv[5])

    # connect
    hosts = cloudlab_sync.hosts_from_manifest(manifest_path, max_node)
    if not max_node: max_node = len(hosts)
    nodes, node_ids = cloudlab_sync.connect_to_hosts(
        hosts, cloudlab_sync.USER, None, None)

    # clean up old controller processes that may be holding sockets
    # "power_controlle" is not a typo, unfortunately
    rgrp_res = nodes.run("sudo pkill -TERM power_controlle", hide='both', warn=True)

    # run
    print(f"TEST PARAMS:\n\tCtl period: {ctl_period} ns\n\tPow period: {pow_period} ns\n\tNode count: {max_node}")
    print("Running test...", end='', flush=True)
    RUN_DIR = f"/users/{cloudlab_sync.USER}/code/loco/bin"
    TIMEOUT_SECS = 60
    ctl_cmd = f"cd {RUN_DIR} && sudo chrt 50 ./power_controller {ctl_period} ctl {max_node}"
    pow_cmd = f"cd {RUN_DIR} && sudo chrt 50 ./power_controller {pow_period} pow {max_node}"

    rems = []
    node0 = None
    for nd in nodes:
        if node_ids[nd] == 0:
            node0 = nd

    rem = ssh.runners.Remote(node0)
    rem.run(ctl_cmd, asynchronous=True)
    rem.start_timer(TIMEOUT_SECS)
    rems.append(rem)
    for nd in nodes:
        if nd != node0 and node_ids[nd] < max_node:
            rem = ssh.runners.Remote(nd)
            rem.run(pow_cmd, asynchronous=True)
            rem.start_timer(TIMEOUT_SECS)
            rems.append(rem)
            
    for rem in rems:
        rem.make_promise().join()
            
    print("done.")

    # get results
    LOCAL_FILE = os.path.join(local_data_path,
            f"ctl_{int(ctl_period/1000)}u_{int(pow_period/1000)}u_1c{max_node-1}p.log")
    print(f"Saving results to {LOCAL_FILE}...", end='', flush=True)
    node0.get(os.path.join(RUN_DIR, "ctl.log"), local=LOCAL_FILE)
    print("done.")

