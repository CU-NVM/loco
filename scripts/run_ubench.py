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

LOCOBINDIR = "~/code/loco/bin"
MPI_BINDIR = "~/code/comparisons/mpi-micro"

LOCK_STATS = [ 'thrup' ]
BAR_STATS = LOCK_STATS + ['median', 'p90', 'p99', 'min', 'max']
TX_STATS = BAR_STATS

SAMPLE_COUNT = 5
MIN_NODE = 2
MAX_NODE = 7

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

def write_statline(sysname, sidx, num_nodes, stat_keys, out_fd, parsed):
    # sysname, sample idx, mean, sd, median, p90, p99, min, max
    line = f"{sysname} {num_nodes} {sidx} "
    for k in stat_keys:
        line += f"{parsed[k]} "
    line = line[:-1] + '\n'

    out_fd.write(line)
    return line

def get_root_node(node_ids):
    for nd, iD in node_ids.items():
        if iD == 0: return nd
    raise RuntimeError("No node 0??")

def run_one_loco(nodes, prim, root_node, num_nodes):
    cmd = f"cd {LOCO_BINDIR} && ./{prim}_lat_test {num_nodes}"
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

def run_one_mpi(root_node, prim, num_nodes):
    cmd = (f"cd {MPI_BINDIR} && ./mpirun_roce.sh -n {num_nodes} "
            f"--map-by ppr:1:node bin/mpi-{prim}")

    res_fd = tempfile.TemporaryFile(mode='w+')

    root_node.run(cmd, out_stream=res_fd)

    return parse_statline(res_fd)

if __name__ == "__main__":
    
    if len(sys.argv) != 3:
        print(f"Usage: {sys.argv[0]} <manifest path> <output data file>")
        sys.exit(1)

    # select bench based on argv[0]
    comps = sys.argv[0].split('_')
    if len(comps) != 3:
        raise RuntimeError("Malformed argv0")

    prim = comps[1]
    if prim not in ["bar", "lock", "tx"]:
        raise RuntimeError(f"Unknown benchmark primitive '{prim}'")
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
        for num_nodes in range(MIN_NODE, MAX_NODE+1):
            nodes, node_ids = cs.connect_to_hosts(hosts, user, 
                None, num_nodes)
            root_node = get_root_node(node_ids)

            for sidx in range(SAMPLE_COUNT):
                parsed = run_one_loco(nodes, prim, root_node, num_nodes)
                print(
                    write_statline("loco", sidx, num_nodes, stat_keys, out_fd, parsed),
                    flush=True
                )

            for sidx in range(SAMPLE_COUNT):
                parsed = run_one_mpi(root_node, prim, num_nodes)
                print(
                    write_statline("openmpi", sidx, num_nodes, stat_keys, out_fd, parsed),
                    flush=True
                )

            nodes.close()

    sys.exit(0)

