#!/usr/bin/python3
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import os
import sys
import cloudlab_sync as cs
import fabric as ssh
import tempfile

LOCO_BINDIR = "~/code/loco/bin"
MPI_BINDIR = "~/code/comparisons/mpi-micro"

SAMPLE_COUNT = 1
MIN_NODE = 3
MAX_NODE = 7
NODE_STEP = 2
MIN_THR = 2
MAX_THR = 16
THR_STEP = 2

OMPI_LOCK_PER_RANK = 341
LOCO_MAX_LOCK_PER_NODE = 8192 

def parse_statline(res_fd):
    res_fd.seek(0)
    line = res_fd.readlines()[-1]
    res_fd.close()
    
    parsed = {}
    vals = line.split()

    for v in vals:
        kv = v.split('=')
        if len(kv) != 2:
            raise RuntimeError(f"Malformed kv entry: {v}")
        parsed[kv[0]] = float(kv[1])
    return parsed

def run_one_loco(nodes, root_node, num_nodes, num_thr, num_locks):
    cmd = f"cd {LOCO_BINDIR} && ./lock_lat_test {num_nodes} {num_thr} {num_locks}"
    assert(len(nodes) == num_nodes)

    res_fd = tempfile.TemporaryFile(mode='w+')

    root_run = root_node.run(cmd, asynchronous=True, out_stream=res_fd)

    leaf_runs = []
    for nd in nodes:
        if nd != root_node:
            leaf_runs.append(nd.run(cmd, asynchronous=True))
    
    root_run.join()         
    for run in leaf_runs: run.join()

    return parse_statline(res_fd)

def run_one_mpi(root_node, num_nodes, num_thr, num_locks):
    num_ranks = num_nodes * num_thr
    cmd = (f"cd {MPI_BINDIR} && ./mpirun_roce.sh "
            f"--map-by ppr:{num_thr}:node:OVERSUBSCRIBE "
            f"-n {num_ranks} bin/mpi-lock {num_locks}" )

    res_fd = tempfile.TemporaryFile(mode='w+')

    root_node.run(cmd, out_stream=res_fd)

    return parse_statline(res_fd)

def get_root_node(node_ids):
    for nd, iD in node_ids.items():
        if iD == 0: return nd
    raise RuntimeError("No node 0??")

if __name__ == "__main__":
        
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <manifest path>")
        sys.exit(1)

    manifest = os.path.realpath(sys.argv[1])

    hosts = cs.hosts_from_manifest(manifest)
    user = cs.USER

    for num_nodes in range(MIN_NODE, MAX_NODE+1, NODE_STEP):
        for num_thr in range(MIN_THR, MAX_THR+1, THR_STEP):
            # refresh ssh connections periodically
            nodes, node_ids = cs.connect_to_hosts(hosts, user, 
                None, num_nodes, False)
            root_node = get_root_node(node_ids)
            
            ompi_locks = num_nodes * num_thr * OMPI_LOCK_PER_RANK
            loco_locks = min(ompi_locks, num_nodes*LOCO_MAX_LOCK_PER_NODE)

            for sidx in range(SAMPLE_COUNT):
                print(f"loco {num_nodes} {num_thr} {loco_locks} {sidx} ", end='', flush=True)
                parsed = run_one_loco(nodes, root_node, num_nodes, num_thr, loco_locks)
                print(f"{parsed['thrup']}")

            for sidx in range(SAMPLE_COUNT):
                print(f"openmpi {num_nodes} {num_thr} {ompi_locks} {sidx} ", end='', flush=True)
                parsed = run_one_mpi(root_node, num_nodes, num_thr, ompi_locks)
                print(f"{parsed['thrup']}")

            nodes.close()

    sys.exit(0)
