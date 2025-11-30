#!/usr/bin/python3 -u
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import os
import sys
import statistics as stats

METRICS = ["mean", "sd", "median", "p90", "p99", "min", "max"]
SYSNAMES_FANCY = {
    "loco" : "LOCO",
    "openmpi" : "OpenMPI"
}

if __name__ == "__main__":
    if len(sys.argv) != 4:
        print(f"Usage: {sys.argv[0]} <metric> <infile> <outfile>")
        sys.exit(1)

    metric = sys.argv[1]
    if not metric in METRICS:
        print(f"Unknown metric '{metric}'")
        sys.ext(1)
    m_idx = METRICS.index(metric)

    inpath = sys.argv[2]
    outpath = sys.argv[3]

    # aggregate data into one point per (sys, node count)
    # data maps sys->count->val
    data = {}
    with open(inpath) as infile:
        for line in infile.readlines():
            comps = line.split(' ')
            if len(comps) < (m_idx + 4):
               raise RuntimeError("Metric not present (or malformed line)")
            sysname = comps[0]
            node_count = int(comps[1])
            val = float(comps[m_idx + 3])
           
            if not sysname in data:
                data[sysname] = {}
            if not node_count in data[sysname]:
                data[sysname][node_count] = []
            data[sysname][node_count].append(val)
    
    # aggregate values into scalar means
    for sysname in data.keys():
        for count in data[sysname].keys():
            data[sysname][count] = stats.fmean(data[sysname][count])

    # write out as a LaTeX table of system,count,value
    # note that this format requires package 'multirow'
    with open(outpath, 'w') as outfile:
        outfile.write("% NOTE: this file was automatically generated\n")
        # open tag
        outfile.write("\\begin{tabular}{ |c|c|c| }\n\\hline\n")
        # row titles
        outfile.write(f"System & Node count & {metric.capitalize()} Latency \\\\")
        outfile.write("\n\\hline\n")

        for sysname in data.keys():
            num_counts = len(data[sysname])
            fancy = SYSNAMES_FANCY[sysname]
            outfile.write(f"\\multirow{{{num_counts}}}{{4em}}{{{fancy}}} ")
            for count, val in data[sysname].items():
                outfile.write(f"& {count} & {val:.3e} \\\\\n\\hline\n")
        outfile.write("\\end{tabular}")

    sys.exit(0)

