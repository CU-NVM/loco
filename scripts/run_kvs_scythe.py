#!/usr/bin/python3 -u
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


# params
UTIL_RAT = 0.8
SAMPLE_COUNT = 5

MIN_NODE = 3 #defualt is 3
NODE_STEP = 2

MIN_THR = 2
SCYTHE_MAX_THR = 20
THR_STEP = 2

READ_RATS = [1.0, 0.5, 0.0]

KEYSPACE = 1024 * 1024 * 10
KEYDIST = "uniform"

SCYTHE_BINDIR = "~/code/comparisons/scythe/build/benchmark" 

BENCH_DURATION = 20 # seconds

BENCH_RUN_TIMEOUT = 600 #seconds



SCYTHE_COROUTINE_COUNT = 3
SCYTHE_BENCHMARK = "micro"
SCYTHE_OBJ_NUM = 1000000
if KEYDIST == "uniform":
    SCYTHE_EXPONENT = 1 
    SCYTHE_SKEW = 0   
else:
    SCYTHE_EXPONENT=.99
    SCYTHE_SKEW=1
SCYTHE_TASKS = 1000000
def run_one_scythe(nodes, num_node, num_thr ,read_rat):
    # -r <c | s> 
    # -a <server_ip> (WILL THIS WORK WITH root_node etc.??)
    # -t <thread_count>
    # -b <benchmark>
    # FOR CLIENT ONLY:
    # -c <coroutine_count>
    # --read_ratio <read_ratio>
    # --insert_ratio <insert_ratio>
    nread = int(read_rat * 100.0)
    nwrite = 100 - nread
    
    root_node = "10.10.1.1" #this will always be node0 on the experiment network

    #This cmd is only for clients
    cmd = (f"cd {SCYTHE_BINDIR} && ./bench_runner -r c -a {root_node} "
           f"-t {num_thr} -c {SCYTHE_COROUTINE_COUNT} -b {SCYTHE_BENCHMARK} "
           f"--read_ratio {nread} --insert_ratio {nwrite} "
           f"--obj_num {SCYTHE_OBJ_NUM} --exponent {SCYTHE_EXPONENT} "
           f"--task {SCYTHE_TASKS} --skew {SCYTHE_SKEW}")
    
    print(f"scythe {KEYDIST} {num_node} {num_thr} {read_rat} ", 
            end='', flush=True)
    res_fds = [ tempfile.TemporaryFile(mode='w+') for i in range(num_node) ]

    runs = [ nd.run(cmd, asynchronous=True, out_stream=rfd,
                                timeout=BENCH_RUN_TIMEOUT)
            for nd, rfd in zip(nodes[1:], res_fds[1:]) ]
    
    serverrun = nodes[0].run(f"cd {SCYTHE_BINDIR} && " 
                  f"./bench_runner -r s -a {root_node} -t {num_thr} "
                  f"-b {SCYTHE_BENCHMARK} ", asynchronous=True,timeout=BENCH_RUN_TIMEOUT)

    for run in runs: run.join()

    nodes[0].run(f"pkill -9 bench_runner")
    max_lat = 0.0
    total_ops = 0
    for rfd in res_fds[1:]:
        rfd.seek(0)
        res_line = rfd.readlines()[-1].split(' ') 
        bench_lat = float(res_line[0])
        ops = int(res_line[1])

        if bench_lat > max_lat:
            max_lat = bench_lat
        total_ops += ops
        rfd.close()

    print(f"{(float(total_ops * 1000000) / max_lat)}", flush=True)
    #serverrun.join()

 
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
        run_one_scythe(nodes, node_count,thr_count, read_rat)
        nodes.close()

    else: 
        print("Batch mode:")
    
        # sometimes the SSH connections get stale (??),
        # so we recreate them for each new data point
        for rat in READ_RATS:
            for num_nodes in range(MIN_NODE, MAX_NODE+1, NODE_STEP):
                for num_thr in range(MIN_THR, SCYTHE_MAX_THR+1, THR_STEP):
                    nodes, node_ids = cloudlab_sync.connect_to_hosts(
                        hosts, user, None, num_nodes, False)
                    for i in range(SAMPLE_COUNT):
                        run_one_scythe(nodes, num_nodes, num_thr, rat) 
                        nodes.close() 


   
