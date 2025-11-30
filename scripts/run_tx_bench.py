#!/usr/bin/python -u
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

TX_STATS = ['thrup']

SAMPLE_COUNT = 5
MIN_NODE = 3
MAX_NODE = 7
NODE_STEP = 2
MIN_THR = 2
MAX_THR = 16
THR_STEP = 2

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

def write_statline(sysname, sidx, num_nodes, num_thr, stat_keys, out_fd, parsed):
    line = f"{sysname} {num_nodes} {num_thr} {sidx} "
    for k in stat_keys:
        line += f"{parsed[k]} "
    line = line[:-1] + '\n'

    out_fd.write(line)
    return line

def get_root_node(node_ids):
    for nd, iD in node_ids.items():
        if iD == 0: return nd
    raise RuntimeError("No node 0??")

def run_one_loco(nodes, prim, root_node, num_nodes, num_thr):
    cmd = f"cd {LOCO_BINDIR} && ./{prim}_lat_test {num_nodes} {num_thr}"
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

def run_one_mpi(root_node, prim, num_nodes, num_thr):
    num_ranks = num_nodes * num_thr
    cmd = (f"cd {MPI_BINDIR} && ./mpirun_roce.sh "
            f"--map-by ppr:{num_thr}:node:OVERSUBSCRIBE "
            f"-n {num_ranks} bin/mpi-{prim}" )

    res_fd = tempfile.TemporaryFile(mode='w+')

    root_node.run(cmd, out_stream=res_fd)

    return parse_statline(res_fd)

if __name__ == "__main__":
    
    if len(sys.argv) != 3:
        print(f"Usage: {sys.argv[0]} <manifest path> <output data file>")
        sys.exit(1)

    prim = "tx"
    print(f"Benchmarking {prim}")

    stat_keys = eval(f"{prim.upper()}_STATS")
    if stat_keys is None:
        raise RuntimeError(f"Could not find stat set for {prim}")
        
    outfile = os.path.realpath(sys.argv[2])
    print(f"Saving results to {outfile}")

    manifest_path = os.path.realpath(sys.argv[1])
    hosts = cs.hosts_from_manifest(manifest_path)
    user = cs.USER

    with open(outfile, 'w') as out_fd:
        for num_nodes in range(MIN_NODE, MAX_NODE+1, NODE_STEP):
            for num_thr in range(MIN_THR, MAX_THR+1, THR_STEP):
                # refresh ssh connections periodically
                nodes, node_ids = cs.connect_to_hosts(hosts, user, 
                    None, num_nodes)
                root_node = get_root_node(node_ids)

                for sidx in range(SAMPLE_COUNT):
                    parsed = run_one_loco(nodes, prim, root_node, num_nodes, num_thr)
                    print(
                        write_statline("loco", sidx, num_nodes, num_thr, stat_keys, out_fd, parsed),
                        flush=True
                    )

                for sidx in range(SAMPLE_COUNT):
                    parsed = run_one_mpi(root_node, prim, num_nodes, num_thr)
                    print(
                        write_statline("openmpi", sidx, num_nodes, num_thr, stat_keys, out_fd, parsed),
                        flush=True
                    )

            nodes.close()

    sys.exit(0)

