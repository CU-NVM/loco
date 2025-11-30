#!/usr/bin/python
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import matplotlib.pyplot as pl
import numpy as np
import sys
import os
import shutil as sh
import copy

def print_violation_clusters(lats, dline, min_clust):
    periods = []
    odl = []
    for lat in lats:
        if lat > dline:
            odl.append(lat)
        elif len(odl) > 0:
            if len(odl) > min_clust:
                periods.append(odl)
            odl = []
    
    print(f"Clustered violations (thresh={dline} ns, min cluster={min_clust}):")
    if len(periods) == 0:
        print("\tNo threshold violations.")
    else:
        for p in periods:
            print(f"\tTotal: {sum(p)} ns; Series : {p}")


def print_stats(nums):
    snums = sorted(nums)
    N = len(snums)
    #print_violation_clusters(nums, 10000, 2)
    print(f"Min: {snums[0]} Max: {snums[-1]}")
    print("Percentiles: ")
    print(f"\t50: {snums[int(N/2)]}")
    print(f"\t90: {snums[int(N * 9/10)]}")
    print(f"\t99: {snums[int(N * 99/100)]}")
    print(f"\t99.9: {snums[int(N * 999/1000)]}")
    print(f"\t99.99: {snums[int(N * 9999/10000)]}")
    print(f"\t99.999: {snums[int(N * 99999/100000)]}", flush=True)

def plot_lats(data_path, fmt):
    basename = os.path.splitext(os.path.basename(data_path))[0]
    fbase = basename.split('_')
    n = int(fbase[1][:-1])

    lats = []
    with open(data_path) as data_fd:
        for line in data_fd.readlines():
            lats.append(np.uint32(line))
    print(f"Summary stats for {n} nodes (all values ns):")
    print_stats(lats)

    lats = np.array(lats)
    BIN_RATIO = 100 # number of values per bin
    fig = pl.figure()
    h, b = np.histogram(lats, bins=int(len(lats) / BIN_RATIO))
    fig.gca().plot(b[:-1], h, fmt)
    fig.gca().set_xlabel("Round-trip latency [ns]")
    fig.gca().set_ylabel("Absolute frequency")
    fig.suptitle(f"RDMA latency distribution for {n} nodes, {len(lats)} samples")
    fig.savefig(os.path.join("plots", basename + ".png"))


if __name__ == "__main__":
    try:
        os.mkdir("plots")
    except FileExistsError as err:
        sh.rmtree("plots")
        os.mkdir("plots")

    for data_path in os.listdir():
        if not data_path.endswith(".log"): continue

        plot_lats(data_path, '-k')

