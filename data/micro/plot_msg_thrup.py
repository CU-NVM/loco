#!/usr/bin/python3
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import os
import sys
import matplotlib.pyplot as plot
import statistics as stats
import math

OUTFILE = "msg_thrup.pdf"

FANCY_NAMES = {
    "loco" : "LOCO",
    "openmpi" : "OpenMPI"
}

FANCY_COLORS = {
    "loco" : 'b',
    "openmpi" : 'tab:pink'
}

FANCY_MARKERS = {
    "loco" : { 3: '^', 5: '>', 7: 'v' },
    "openmpi" : { 3: '2', 5: '4', 7: '1' }
}

FANCY_MSIZE = { "loco" : 6.0, "openmpi" : 10.0 }


if __name__ == "__main__":

    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <data file>")
        sys.exit(1)

    # get data
    # map conf -> node count -> thread count -> samples
    data = {}
    with open(sys.argv[1]) as fd:
        for line in fd.readlines():
            comps = line.split(' ')
            if len(comps) != 5:
                raise RuntimeError("Malformed input line")
            conf = comps[0]
            ncount = int(comps[1])
            wcount = int(comps[2])

            thrup = float(comps[4])

            if not conf in data:
                data[conf] = {}
            if not ncount in data[conf]:
                data[conf][ncount] = {}
            if not wcount in data[conf][ncount]:
                data[conf][ncount][wcount] = []

            data[conf][ncount][wcount].append(thrup)

    # plot data
    fig = plot.figure()
    ax = fig.gca()

    for conf in data:
        for ncount in data[conf]:
            series = []
            errs = []
            xvals = []
            for wcount in data[conf][ncount]:
                xvals.append(wcount)
                thrups = data[conf][ncount][wcount]
                series.append(stats.mean(thrups))
                errs.append(stats.stdev(thrups))
            label = f"{FANCY_NAMES[conf]}, {ncount} nodes"
            ax.plot(xvals, series, label=label, color=FANCY_COLORS[conf],
                marker=FANCY_MARKERS[conf][ncount], markersize=FANCY_MSIZE[conf])

    ax.set_title("Broadcast throughput")
    ax.set_ylabel("Broadcasts/sec")
    ax.set_xlabel("Number of outstanding broadcasts")
    ax.set_xscale("log")
    # power-of-two xticks
    xticklab = [ f"$2^{{{int(math.log2(v))}}}$" for v in xvals ]
    ax.set_xticks(xvals, labels=xticklab)
    # concise yticks
    ax.set_ylim(bottom=0)
    yticklab = [ f"{int(v/1000)}K" for v in ax.get_yticks() ]
    ax.set_yticks(ax.get_yticks(), labels=yticklab)

    ax.legend(loc='lower right')

    fig.savefig(OUTFILE)
