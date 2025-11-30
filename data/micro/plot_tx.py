#!/usr/bin/python3 -u
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import sys
import matplotlib.pyplot as plot
import statistics as stats

FIG_WIDTH_IN = 10
FIG_HEIGHT_IN = 4
FIG_TITLE_PTS = 20.0
FIG_TICK_PTS = 15.0

SYS_COLORS = {
    "loco" : 'b',
    "openmpi" : 'tab:pink'
}
SYS_NAMES = {
    "loco" : "LOCO",
    "openmpi" : "OpenMPI"
}
SYS_MARKERS = {
    "loco" : {
        3 : '^',
        5 : '>',
        7 : 'v'
    },
    "openmpi" : {
        3: '2',
        5: '4',
        7: '1'
    }
}
SYS_MSIZE = {
    "loco" : 5.0,
    "openmpi" : 15.0
}

MIN_THR = 2
MAX_THR = 16 # TODO
THR_STEP = 2

def stdev(v):
    if len(v) == 1: 
        return 0.0
    else:
        return stats.stdev(v)

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <data file>\n")
        sys.exit(1)

    # read data
    # in format sysname -> node count -> thread count -> val(s)
    data = {}
    infile = sys.argv[1]
    slock_mode = infile.startswith("single_lock")
    with open(sys.argv[1]) as in_fd:
        for line in in_fd.readlines():
            comps = line.split()
            name = comps[0]
            nc = int(comps[1])
            tc = int(comps[2])
            # discard sample index, and lock count for single lock
            vi = 5 if slock_mode else 4
            val = float(comps[vi])

            if not name in data:
                data[name] = {}
            if not nc in data[name]:
                data[name][nc] = {}
            if not tc in data[name][nc]:
                data[name][nc][tc] = []
            data[name][nc][tc].append(val)

    unit_name = "Mops" if slock_mode else "Kops"
    unit_div = 1e6 if slock_mode else 1e3
    
    # aggregate samples
    for n in data.keys():
        for nc in data[n].keys():
            for tc in data[n][nc].keys():
                geom = (stats.geometric_mean(data[n][nc][tc])) / unit_div
                sd = (stdev(data[n][nc][tc])) / unit_div
                data[n][nc][tc] = (geom, sd)

    # plot
    # each data[nc] is one series, each data[nc][tc] is one point
    xvals = range(MIN_THR, MAX_THR+1, THR_STEP)

    fig = plot.figure()
    ax = fig.gca()

    for sysname in data.keys():
        for nc in data[sysname].keys():
            yvals, yerrs = list(zip(*[ data[sysname][nc][tc] for tc in xvals ]))
            label = f"{SYS_NAMES[sysname]} ({nc} nodes)"
        
            # error bars are not that interesting
            #ax.errorbar(xvals, yvals, yerr=yerrs, color=SYS_COLORS[sysname],
            #    marker=SYS_MARKERS[sysname][nc], label=label, capsize=4.0)
            ax.plot(xvals, yvals, color=SYS_COLORS[sysname],
                marker=SYS_MARKERS[sysname][nc], label=label,
                markersize=SYS_MSIZE[sysname])

    if infile.startswith("single_lock"):
        title = "Single lock throughput"
        outfile = "single-lock-plot.pdf"
    else:
        title = "Transactional locking throughput"
        outfile = "tx-plot.pdf"

    ax.set_title(title, fontsize=FIG_TITLE_PTS)
    ax.set_xlabel("Threads/ranks per node", fontsize=FIG_TITLE_PTS)
    ax.set_ylabel(f"Throughput\n[{unit_name}/sec]", fontsize=FIG_TITLE_PTS) 
    ax.tick_params(axis='both', labelsize=FIG_TICK_PTS)
    ax.legend(fontsize='x-large')

    fig.set_size_inches(FIG_WIDTH_IN, FIG_HEIGHT_IN)
    fig.subplots_adjust(bottom=0.2, left=0.13, right=0.98)
    fig.savefig(outfile, dpi='figure')
