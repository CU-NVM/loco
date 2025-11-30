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
    print(f"Usage: {sys.argv[0]} <node manifest> <local data dir> [<max node>]")
    sys.exit(code)

MAX_CTL_PERIOD = 1000000000 # 1 s
MIN_CTL_PERIOD = 10000 # 10 us
MAX_POW_PERIOD = 10000 # 10 us
MIN_POW_PERIOD = 1000 # 1 us

if __name__ == "__main__":
    # get args
    if (len(sys.argv) < 3 or len(sys.argv) > 4):
        usage_and_exit(1)

    manifest_path = sys.argv[1]
    if not os.path.exists(manifest_path):
        print(f"Could not open manifest at \"{manifest_path}\"")
        usage_and_exit(1)

    local_data_path = sys.argv[2]
    if not os.path.isdir(local_data_path):
        print(f"Path \"{local_data_path}\" does not exist or is not a directory")
        usage_and_exit(1)
    
    max_node = None
    if len(sys.argv) == 4:
        max_node = int(sys.argv[3])

    # connect
    hosts = cloudlab_sync.hosts_from_manifest(manifest_path, max_node)
    if not max_node: max_node = len(hosts)
    nodes, node_ids = cloudlab_sync.connect_to_hosts(hosts, cloudlab_sync.USER)

    # clean up old processes that may be holding sockets
    nodes.run("sudo pkill -TERM lat_test", hide='both', warn=True)

    # run
    print("Gathering measurements...", end='', flush=True)
    RUN_DIR = f"/users/{cloudlab_sync.USER}/code/loco/bin"
    TIMEOUT_SECS = 60
    root_cmd = f"cd {RUN_DIR} && sudo chrt 50 ./lat_test root {max_node}"
    leaf_cmd = f"cd {RUN_DIR} && sudo chrt 50 ./lat_test leaf {max_node}"

    rems = []
    node0 = None
    for nd in nodes:
        if node_ids[nd] == 0:
            node0 = nd

    rem = ssh.runners.Remote(node0)
    rem.run(root_cmd, asynchronous=True)
    rem.start_timer(TIMEOUT_SECS)
    rems.append(rem)
    for nd in nodes:
        if nd != node0 and node_ids[nd] < max_node:
            rem = ssh.runners.Remote(nd)
            rem.run(leaf_cmd, asynchronous=True)
            rem.start_timer(TIMEOUT_SECS)
            rems.append(rem)
            
    for rem in rems:
        rem.make_promise().join()
            
    print("done.")

    # get results
    LOCAL_FILE = os.path.join(local_data_path, f"root_{max_node}n.log")
    print(f"Saving results to {LOCAL_FILE}...", end='', flush=True)
    node0.get(os.path.join(RUN_DIR, "root.log"), local=LOCAL_FILE)
    print("done.")

