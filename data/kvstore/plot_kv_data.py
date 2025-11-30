#!/usr/bin/python3 -u
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import sys
import os
import matplotlib.pyplot as plt
from matplotlib.transforms import Bbox
import numpy as np
from statistics import geometric_mean

FIG_WIDTH_IN = 10
FIG_HEIGHT_IN = 6
FIG_TITLE_PTS = 20.0
FIG_TICK_PTS = 15.0

# If PLOT_LEGEND is true, an image containing only the legend is generated.
# Otherwise we generate plots with no legend.
PLOT_LEGEND = True

FANCY_MARKERS = {
    "loco" : {
        "3node" : '^',
        "5node" : '>',
        "7node" : 'v'
    },
    "loco-lwin" : {
        "3node" : '^',
        "5node" : '>',
        "7node" : 'v'
    },
    "sherman" : {
        "3node" : '2',
        "5node" : '4',
        "7node" : '1'
    },
    "scythe" : {
        "3node" : '3',
        "5node" : '8',
        "7node" : 's'
    },
    "redis" : {
        "3node" : 'x',
        "5node" : 'd',
        "7node" : '*'
    }
}

FANCY_SYSNAMES = {
    "loco" : "LOCO",
    "loco-lwin" : "LOCO", #large window??
    "sherman" : "Sherman",
    "scythe" : "Scythe",
    "redis" : "Redis"
}

FANCY_COLORS = {
    "loco" : 'b',
    "loco-lwin" : 'r',
    "sherman" : 'g',
    "scythe" : 'y',
    "redis" : 'k'
}

FANCY_MSIZE = {
    "loco" : 5.0,
    "loco-lwin" : 5.0,
    "sherman" : 10.0,
    "scythe" : 5.0,
    "redis" : 5.0
}

def fancy_fmt(desc):
    comp = desc.split('-')
    if len(comp) == 2:
        lsty = 'solid'
        color = FANCY_COLORS[comp[0]] 
        msty = FANCY_MARKERS[comp[0]][comp[1]]
        nodes = int(comp[1].removesuffix("node"))
    elif len(comp) == 3:
        lsty = 'dotted'
        color = 'r'
        msty = FANCY_MARKERS[comp[0]][comp[2]]
        nodes = int(comp[2].removesuffix("node"))
    else:
        raise RuntimeError("bad desc")

    
    msz = FANCY_MSIZE[comp[0]]
    
    label = f"{FANCY_SYSNAMES[comp[0]]}, {nodes} nodes"

    if len(comp) == 3:
        label += ", large window"

    return lsty, msty, msz, color, label

def read_data(path):
    # data maps keydist+read_rat->sys+node_count->thread_count->sample list
    data = {}
    with open(path, 'r') as fd:
        for line in fd.readlines():
            comps = line.split(' ')
            if len(comps) != 6:
                raise RuntimeError("Malformed data entry!")
            kdist_rrat = f"{comps[1]}-{comps[4]}"
            if kdist_rrat not in data:
                data[kdist_rrat] = {}
            sys_ncount = f"{comps[0]}-{comps[2]}node"
            if sys_ncount not in data[kdist_rrat]:
                data[kdist_rrat][sys_ncount] = {}
            tcount = int(comps[3])
            thrup = float(comps[5]) / 1e6
            if tcount not in data[kdist_rrat][sys_ncount]:
                data[kdist_rrat][sys_ncount][tcount] = []
            data[kdist_rrat][sys_ncount][tcount].append(thrup)
    return data

if __name__ == "__main__":
    if len(sys.argv) < 2 or len(sys.argv) > 3:
        raise RuntimeError("Incorrect args")

    data_file = sys.argv[1]
    data = read_data(data_file)

    # extra_data = None
    # if len(sys.argv) > 1:
    #     extra_data = read_data(sys.argv[2])

    fig, subax = plt.subplots(1, 3, squeeze=True)
    for ax, dtup in zip(subax, data.items()):
        kdist_rrat = dtup[0]
        subdat = dtup[1]
        # each sys_ncount is a data series (line),
        # where each point is a list of samples to be averaged
        for sys_ncount, series in subdat.items():
            xvals = series.keys()
            yvals = [ geometric_mean(samples) for samples in series.values() ]
            lsty, msty, msz, clr, lab = fancy_fmt(sys_ncount)
            ax.plot(xvals, yvals, color=clr, 
                linestyle=lsty, marker=msty, markersize=msz, label=lab)
        # if extra_data is not None:
        #     for sys_ncount, series in extra_data[kdist_rrat].items():
        #         xvals = series.keys()
        #         yvals = [ geometric_mean(samples) for samples in series.values() ]
        #         lsty, msty, msz, clr, lab = fancy_fmt(sys_ncount + "-bigwin")
        #         ax.plot(xvals, yvals, color=clr, 
        #             linestyle=lsty, marker=msty, markersize=msz, label=lab)
            
        comps = kdist_rrat.split('-')
        rrat = float(comps[1])
        rpct = int(rrat * 100)
        title = f"{rpct}% reads" if rpct != 0.0 else "100% writes"
        ax.set_title(title, fontsize=FIG_TITLE_PTS)
        ax.set_ylim(bottom=0)
        ax.tick_params(axis='both', labelsize=FIG_TICK_PTS)

    subax[0].set_ylabel("Throughput [Mops/sec]", fontsize=FIG_TITLE_PTS)
    subax[1].set_xlabel("Per-node thread count", fontsize=FIG_TITLE_PTS)
    if PLOT_LEGEND:
        subax[2].legend(bbox_to_anchor=(-2.65, -0.5), borderaxespad=0.0,
            loc= 'lower left', fontsize='small', ncol=3)

    kdist = data_file.split('.')[0].capitalize()
    fig.suptitle(f"{kdist} key distribution", fontsize=FIG_TITLE_PTS,
        fontweight='bold')
    #fig.tight_layout()
    fig.subplots_adjust(left=0.1, right=0.98, wspace=0.15)
    if PLOT_LEGEND:
        fig.subplots_adjust(bottom=0.3)

    fig.set_size_inches(FIG_WIDTH_IN, FIG_HEIGHT_IN)
    fcomp = data_file.rsplit('.', maxsplit=1)
    if PLOT_LEGEND:
        img_file = "legend.pdf"
        fig.savefig(img_file, dpi='figure', bbox_inches=Bbox([[0, 0], [7, 1]])) #0.8 ->
    else:
        img_file = f"{fcomp[0]}.pdf"
        fig.savefig(img_file, dpi='figure')
