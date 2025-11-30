#!/usr/bin/python3 -u
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import os, sys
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
FILEXT = "pdf"

FANCY_SYSNAMES = {
    "loco" : "LOCO",
    "openmpi" : "OpenMPI"
}

# expected structure for data: sysname -> metric -> count -> val
def plot_group(data, metric, ylab, xlab, title, fname, err_metric=None):
    # bar width
    width = 0.8 # default
    # space between groups
    space = width *2

    # num_bars is the number of sysnames
    num_bars = len(data)

    # num_groups is the number of counts
    ssys = next(iter(data.keys()))
    num_groups = len(data[ssys][metric])

    # left position of each bar group
    group_space = width*num_bars + space
    base_xvals = [ group_space * i for i in range(num_groups) ]

    # left position of each bar
    xvals = []
    for val in base_xvals:
        xvals += [ val + width * i  for i in range(num_bars) ] 

    # heights of each bar
    yvals = []
    bar_colors = []
    bar_labels = []
    group_labels = data[ssys][metric].keys()
    errvals = None if err_metric is None else []
    for c in group_labels:
        for sys in data.keys():
            yvals.append(data[sys][metric][c])
            bar_colors.append(SYS_COLORS[sys])
            bar_labels.append(FANCY_SYSNAMES[sys])
            if errvals is not None: errvals.append(data[sys][err_metric][c])

    # plot bars
    fig = plot.figure()
    ax = fig.gca()
    bars = ax.bar(xvals, yvals, width=width, align='edge',
        label=bar_labels, color=bar_colors, yerr=errvals,
        capsize=3.5, edgecolor='k')

    ax.set_ylim(bottom=0.0)

    # label bars
    group_center = (width * num_bars) / 2
    tick_xvals = [ v + group_center for v in base_xvals ]
    ax.set_xticks(tick_xvals, group_labels)
    
    # label axes
    ax.set_ylabel(ylab, fontsize=FIG_TITLE_PTS)
    ax.set_xlabel(xlab, fontsize=FIG_TITLE_PTS)
    ax.set_title(title, fontsize=FIG_TITLE_PTS)
    ax.tick_params(axis='both', labelsize=FIG_TICK_PTS)
    
    # build legend -- we only want one set of labels corresponding to all bar groups
    artists = [ bars.patches[i] for i in range(num_bars) ]
    art_labs = []
    for art, lab in zip(artists, data.keys()):
        fancy = FANCY_SYSNAMES[lab]
        art.set_label(fancy)
        art_labs.append(fancy)
    ax.legend(artists, art_labs, loc='upper left', fontsize='x-large')

    # write out
    fig.set_size_inches(FIG_WIDTH_IN, FIG_HEIGHT_IN)
    fig.subplots_adjust(bottom=0.2, left=0.13, right=0.98)
    fig.savefig(fname, dpi=800)

if __name__ == "__main__":

    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <data file>")

    metrics = [ "thrup" ]
    plot_metrics = [ "thrup" ]

    inpath = os.path.realpath(sys.argv[1])

    data = {}
    # initially maintain a list of vals
    with open(inpath) as in_fd:
        for line in in_fd.readlines():
            comps = line.split(' ')
            if len(comps) != len(metrics) + 3:
                raise RuntimeError(f"Malformed line `{line}`")
            sys = comps[0]
            count = comps[1]
            
            for val, metric in zip(comps[3:], metrics):
                if sys not in data: data[sys] = {}
                if metric not in data[sys]: data[sys][metric] = {}
                if count not in data[sys][metric]: data[sys][metric][count] = []
                
                # convert to Kops
                data[sys][metric][count].append(float(val) / 1e3)

    # aggregate lists into scalar means
    for sys in data.keys():
        for metric in data[sys].keys():
            for count in data[sys][metric].keys():
                data[sys][metric][count] = stats.fmean(data[sys][metric][count])

    # plot data
    for metric in plot_metrics:
        err = "sd" if metric == "mean" else None
        plot_group(data, metric, "Throughput\n[Kops/sec]", "Node count",
            f"Single lock throughput", f"single_lock_tp.{FILEXT}",
            err_metric=err)

