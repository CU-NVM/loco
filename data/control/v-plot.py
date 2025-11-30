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

def plot_v(data_file, fmt, xlimit = 5000000):
    # get config from filename
    fbase = os.path.splitext(os.path.basename(data_file))[0].split('_')
    is_ctl = fbase[0] == "ctl"
    ctl_us = float(fbase[1][:-1])
    pow_us = float(fbase[2][:-1])
    ncp = fbase[3].partition('c')
    n_ctl = int(ncp[0])
    n_pow = int(ncp[2][:-1])
    
    # read data
    v = []
    with open(data_file) as data_fd:
        reader = csv.reader(data_fd, quoting=csv.QUOTE_NONNUMERIC)
        for row in reader:
            v.append(row[1])

    # x-axis ticks
    tick_us = ctl_us if is_ctl else pow_us
    t = [ i * tick_us for i in range(len(v)) ]
    
    fig = pl.figure()
    fig.gca().plot(t, v, fmt)

    fig.gca().set_xlabel("Time [us]")
    fig.gca().set_ylabel(f"{'Controller' if is_ctl else 'Plant'} Voltage [V]")
    fig.gca().set_xlim(0, xlimit)
    
    #fig.legend()
    title = f"RDMA control sim\n\
        {n_ctl} controller{'s' if n_ctl > 1 else ''}, {n_pow} plant{'s' if n_pow > 1 else ''}\n\
        Controller tick: {ctl_us} us / Plant tick: {pow_us} us"

    fig.suptitle(title)
    out_path = os.path.join("plots", os.path.splitext(os.path.basename(data_file))[0] + ".png")
    fig.savefig(out_path)

if __name__ == "__main__":
    
    try:
        os.mkdir("plots")
    except FileExistsError as err:
        sh.rmtree("plots")
        os.mkdir("plots")

    for data_path in os.listdir():
        if not data_path.endswith(".log"): continue

        plot_v(data_path, '-k')
   
