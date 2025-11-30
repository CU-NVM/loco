#!/usr/bin/python -u
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import os
import sys
import cloudlab_sync
import tempfile
import fabric as ssh
import time
import json
import math

# params
UTIL_RAT = 0.8
SAMPLE_COUNT = 5

MIN_NODE = 3
NODE_STEP = 2

MIN_THR = 2
MAX_THR = 20
THR_STEP = 2

#READ_RATS = [1.0, 0.95, 0.5, 0.0]
READ_RATS = [1.0, 0.5, 0.0]

# for sherman, these are a compile param
KEYSPACE = 1024 * 1024 * 10
KEYDIST = "uniform"

# for loco and sherman, this is a compile param
REDIS_WINSIZE = 3

LOCO_BINDIR = "~/code/loco/bin"
SHERMAN_BINDIR = "~/code/comparisons/sherman/sherman/build"

# How long to run sherman redis and  after prefilling
# For loco, this is a compile-time parameter
BENCH_DURATION = 20 # seconds

# we assume any run that takes longer than this has hung
BENCH_RUN_TIMEOUT = 1200 #seconds

def run_one_loco(nodes, num_node, num_thr, read_rat):
    # construct a ratio description from the read ratio
    nread = int(read_rat * 100.0)
    nwrite = 100 - nread

    cmd = (f"cd {LOCO_BINDIR} && ./kv_bench {KEYDIST} 0 {KEYSPACE} "
           f"{UTIL_RAT} {nread}:{nwrite}:0:0 {num_node} {num_thr}")
    print(f"loco {KEYDIST} {num_node} {num_thr} {read_rat} ", 
            end='', flush=True)

    res_fds = [ tempfile.TemporaryFile(mode='w+') for i in range(num_node) ]

    runs = [ nd.run(cmd, asynchronous=True, out_stream=rfd,
                                    timeout=BENCH_RUN_TIMEOUT)
                for nd, rfd in zip(nodes, res_fds) ]

    for run in runs: run.join()

    max_lat = 0.0
    total_ops = 0
    for rfd in res_fds:
        rfd.seek(0)
        res_line = rfd.readlines()[-1].split(' ')
        bench_lat = float(res_line[0])
        ops = int(res_line[1])

        if bench_lat > max_lat:
            max_lat = bench_lat
        total_ops += ops
        rfd.close()

    print(f"{float(total_ops) / max_lat}", flush=True)
    
RESULT_SEEK_CHUNK = 4096
def run_one_sherman(root_node, nodes, num_node, num_thr, read_rat):
    rrat = read_rat * 100
    cmd = (f"cd {SHERMAN_BINDIR} && "
        f"./benchmark {num_node} {rrat} {num_thr}")
    print(f"sherman {KEYDIST} {num_node} {num_thr} {read_rat} ", 
            end='', flush=True)

    root_node.run((f"cd {SHERMAN_BINDIR} "
        "&& ../restartMemc.sh"), warn=True, hide=True)
    root_node.run((f"cd {SHERMAN_BINDIR} "
        "&& ../restartMemc.sh"), warn=True, hide=True)

    for nd in nodes:
        nd.run(f"rm -f {SHERMAN_BINDIR}/prefill-notifier")

    # Since we don't know which node will have the cluster throughput
    # eventually, just glob everything into one file and sort it out afterwards
    res_fd = tempfile
    with tempfile.NamedTemporaryFile(mode='w+') as res_fd: 
        runs = []
        for nd in nodes:
            runs.append(nd.run(cmd, asynchronous=True, warn=True,
                        timeout=BENCH_RUN_TIMEOUT,
                        out_stream=res_fd, err_stream=res_fd))
        
        prefill_done = False
        test_cmd = f"test -e {SHERMAN_BINDIR}/prefill-notifier"

        while not prefill_done:
            prefill_done = True
            for nd in nodes:
                res = nd.run(test_cmd, warn=True)
                if (res.exited != 0):
                    prefill_done = False
                    continue
        
        #print("Prefill done")
        time.sleep(BENCH_DURATION)
        for nd in nodes:
            nd.sudo(f"pkill -9 benchmark")

        #print("Bench wait done")
        for run in runs:
            # kill seems to return -1, so there's nothing to check
            # we should be able to catch errors in the parsing stage
            res = run.join()

        #print("All runs joined")
        # reopen file as binary so we can seek properly
        res_fname = os.path.realpath(res_fd.name)
        bres_fd = open(res_fname, mode='rb')
        # get throughput measurement from the file
        bres_fd.seek(0, os.SEEK_END)
        res_size = bres_fd.tell()
        if res_size > RESULT_SEEK_CHUNK:
            read_sz = RESULT_SEEK_CHUNK
            bres_fd.seek(res_size - RESULT_SEEK_CHUNK)
        else:
            read_sz = res_size
            bres_fd.seek(0)
        buf = bres_fd.read(read_sz).decode(encoding='utf-8')
        lines = buf.split('\n')
        bres_fd.close()

        thrup = None
        for line in reversed(lines):
            if not line.startswith("cluster throughput"): continue
            # get the second-to-last value, in case the last one was cut off by being killed
            if thrup is None:
                thrup = True
            elif thrup == True:
                thrup = float(line.split(' ')[2]) * 1e6
                break
        if thrup is None:
            print(lines)
            raise RuntimeError("Could not get throughput")

        print(f"{thrup}", flush=True)

def run_one_redis(root_node, nodes, num_node, num_thr, read_rat):
    print(f"redis {KEYDIST} {num_node} {num_thr} {read_rat} ",
        end='', flush=True)

    # start instances
    # each redis-server instance uses four threads
    ninst = int(math.ceil(num_thr/4))
    servers = []
    for nd in nodes:
        servers.append([])
        for j in range(ninst):
            cmd = (f"cd ~/code/comparisons/redis/cluster_conf/{j} "
                    "&& redis-server redis.conf")
            servers[-1].append(nd.run(cmd, asynchronous=True))

    # start cluster
    cmd = "redis-cli --cluster create --cluster-yes --cluster-replicas 0"
    for i in range(num_node):
        for j in range(ninst):
            cmd += f" 10.10.1.{i+1}:{7000+j}"
    root_node.run(cmd, hide=True)
    
    # prefill 
    fill_per_thr = int((UTIL_RAT * KEYSPACE) / (num_node * ninst))
    # call destination does not matter that much --
    # the operation is passed to all instances
    cmd = f"redis-cli --cluster call 10.10.1.1:7000 DEBUG POPULATE {fill_per_thr} k" 
    root_node.run(cmd, hide=True)

    # run benchmark
    if KEYDIST == "uniform":
        redis_keydist = "R:R"
    elif KEYDIST == "zipfian":
        redis_keydist = "Z:Z"
    else:
        raise RuntimeError("Unknown redis keydist")
    nread = int(read_rat * 100.0)
    nwrite = 100 - nread
    datapath = f"code/comparisons/redis/data_{num_node}_{num_thr}"
    memtier_bin = "code/comparisons/redis/memtier_benchmark/memtier_benchmark"
    cmd = (f"ulimit -n 1048576 && {memtier_bin} --cluster-mode --host 127.0.0.1 -p 7000 "
            f"--test-time={BENCH_DURATION} --ratio={nwrite}:{nread} -c 128 "
            f"-t {num_thr} --data-size=8 --distinct-client-seed --key-prefix='k:' "
            f"--json-out-file={datapath} --key-maximum={KEYSPACE} --key-pattern={redis_keydist}")

    nodes.run(cmd, hide=True)

    # terminate cluster
    nodes.run("sudo killall redis-server")
    nodes.run("cd ~/code/comparisons/redis && find -name cluster.conf -delete")

    # collect results
    op_counts = []
    for n in nodes:
        with tempfile.TemporaryFile() as fd:
            n.get(datapath, local=fd)
            #n.get(datapath, local=f"{n.host}_{num_node}_{num_thr}.json")
            fd.seek(0)
            data = json.load(fd)
            op_counts.append(data["ALL STATS"]["Totals"]["Count"]) 
    thrup = sum(op_counts) / BENCH_DURATION
    print(f"{thrup}", flush=True)



if __name__ == "__main__":
    single_run = False
    if len(sys.argv) == 6:
        single_run = True
    elif len(sys.argv) != 2:
        print("Usage: ./run_kvs.py <node manifest>")
        sys.exit(1)

    manifest_path = sys.argv[1]

    hosts = cloudlab_sync.hosts_from_manifest(manifest_path)
    user = cloudlab_sync.USER

    MAX_NODE = len(hosts)
#    nodes, node_ids = cloudlab_sync.connect_to_hosts(hosts, user, None, MAX_NODE)

    if single_run:
        print("Single run mode:")
        name = sys.argv[2]
        node_count = int(sys.argv[3])
        read_rat = float(sys.argv[4])
        thr_count = int(sys.argv[5])

        nodes, node_ids = cloudlab_sync.connect_to_hosts(hosts, user, None, node_count) 

        if name == "loco":
            run_one_loco(nodes, node_count, thr_count, read_rat)
        elif name == "sherman":
            run_one_sherman(nodes[0], nodes, node_count, 
                    thr_count, read_rat)
        elif name == "redis":
            run_one_redis(nodes[0], nodes, node_count, thr_count, read_rat)
        else:
            raise RuntimeError("Unknown kv type for single run")
        nodes.close()

    else: 
        print("Batch mode:")
    
        # sometimes the SSH connections get stale (??),
        # so we recreate them for each new data point
        for rat in READ_RATS:
            for num_nodes in range(MIN_NODE, MAX_NODE+1, NODE_STEP):
                for num_thr in range(MIN_THR, MAX_THR+1, THR_STEP):
                    nodes, node_ids = cloudlab_sync.connect_to_hosts(
                        hosts, user, None, num_nodes, False)
                    for i in range(SAMPLE_COUNT):
                        run_one_loco(nodes, num_nodes, num_thr, rat)
                    nodes.close() 
                
                for num_thr in range(MIN_THR, MAX_THR+1, THR_STEP):                    
                    nodes, node_ids = cloudlab_sync.connect_to_hosts(
                        hosts, user, None, num_nodes, False)
                    for i in range(SAMPLE_COUNT):
                        run_one_sherman(nodes[0], nodes,
                            num_nodes, num_thr, rat)
                    nodes.close()

                for num_thr in range(MIN_THR, MAX_THR+1, THR_STEP):                    
                    nodes, node_ids = cloudlab_sync.connect_to_hosts(
                        hosts, user, None, num_nodes, False)
                    for i in range(SAMPLE_COUNT):
                        run_one_redis(nodes[0], nodes, num_nodes, num_thr, rat)
                    nodes.close()

