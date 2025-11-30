# Repo Organization Guide

## Directory Tree
~~~~
.
+-- code
|   +-- comparisons
|   |   +-- hcl
|   |   +-- mpi-micro
|   |   +-- redis
|   |   +-- scythe
|   |   +-- sherman
|   +-- deps
|   |   +-- ompi
|   |   +-- rpclib
|   +-- loco
+-- data
|   +-- control
|   +-- kvstore
|   +-- latency
|   +-- micro
+-- scripts
~~~~
## Description
* `code/comparisons/*` Source for other software for comparison purposes. 
    * `code/comparisons/sherman` code for Sherman which implements an efficient key-value store.
    * `code/comparisons/scythe` code for Scythe which implements low-latency transactions and a key-value store.
    * `code/comparisons/mpi-micro` micro-benchmarks for MPI.
    * `code/comparisons/hcl` code for Hermes Container Library - and efficient implementation of several distributed data structures.

* `code/deps` dependencies for `mpi-micro` and `hcl`.


