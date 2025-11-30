#!/usr/bin/python
#
#
# (c) 2025 Regents of the University of Colorado
#
#
import matplotlib.pyplot as pl
import csv
import numpy as np
import os
import shutil as sh

XMAX = 5.0 # seconds
YMAX = 30 # volts
YMIN = 10

SUBP_LEFT=0.1
SUBP_RIGHT=0.99

FANCY_FMT = {
    40.0 : '-k',
    60.0 : '-g',
    80.0 : '-r',
    100.0 : '-b'
}

def plot_v(ax, data_file, ctl_us):
    # read data
    v = []
    with open(data_file) as data_fd:
        reader = csv.reader(data_fd, quoting=csv.QUOTE_NONNUMERIC)
        for row in reader:
            v.append(row[1])

    # x-axis ticks
    ctl_sec = ctl_us / 1e6
    t = [ i * ctl_sec for i in range(len(v)) ]

    ax.plot(t, v, '-k')
    ax.set_title(f"{int(ctl_us)} $\\mu$s period")
    ax.set_xlim(0, XMAX)   
    ax.set_ylim(YMIN, YMAX)

def ctl_us_key(data_path):
    fbase = os.path.splitext(os.path.basename(data_path))[0].split('_')
    ctl_us = float(fbase[1][:-1])
    return ctl_us 

if __name__ == "__main__":
    
    try:
        os.mkdir("plots")
    except FileExistsError as err:
        sh.rmtree("plots")
        os.mkdir("plots")

    # each file corresponds to one data series (line)
    files = []
    for file in os.listdir():
        if not file.endswith(".log"): continue
        files.append(file)
    files = sorted(files, key=ctl_us_key)
    assert(len(files) == 4)

    fig, subax = pl.subplots(2, 2, squeeze=True,
        sharex='all', sharey='all')
    n_ctl = None
    n_pow = None
    pow_us = None
    
    z = 0
    for data_path, ax in zip(files, np.ravel(subax, order='C')):
        fbase = os.path.splitext(os.path.basename(data_path))[0].split('_')
        is_ctl = fbase[0] == "ctl"
        assert(is_ctl)
        ctl_us = float(fbase[1][:-1])
        if pow_us is None:
            pow_us = float(fbase[2][:-1])
        else:
            assert(float(fbase[2][:-1]) == pow_us)
        ncp = fbase[3].partition('c')
        if n_ctl is None:
            n_ctl = int(ncp[0])
            n_pow = int(ncp[2][:-1])
        else:
            assert(int(ncp[0]) == n_ctl and int(ncp[2][:-1]) == n_pow)

        plot_v(ax, data_path, ctl_us)

    # common x and y labels
    # center x label with respect to adjusted borders
    xlab_xpos = SUBP_LEFT + (SUBP_RIGHT - SUBP_LEFT)/2
    fig.text(xlab_xpos, 0.03, "Time [s]", fontsize='x-large',
        ha='center', va='center')
    fig.text(0.03, 0.5, "Output Voltage [V]", fontsize='x-large',
        ha='center', va='center', rotation='vertical')
    
    fig.subplots_adjust(left=SUBP_LEFT, right=SUBP_RIGHT)
    fig.savefig("v-combined.pdf", dpi='figure')
