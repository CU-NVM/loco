/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <iostream>
#include <vector>
#include <algorithm>

#include <mpi.h>
#include "timeops.h"
#include <unistd.h>

using namespace std;

constexpr size_t BENCH_ITERS = 10000;

int main () { 
    MPI_Init(NULL, NULL);

    int my_rank, max_rank;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &max_rank);

    MPI_Comm local_comm;
    MPI_Comm_split_type(MPI_COMM_WORLD, MPI_COMM_TYPE_SHARED,
        my_rank, MPI_INFO_NULL, &local_comm);
    int num_thr;
    MPI_Comm_size(local_comm, &num_thr);

    // Initial barrier
    size_t count = 0;

    MPI_Barrier(MPI_COMM_WORLD);
    timespec start_time = clock_now();

    // timed barriers
    double avg_lat = 0.0;
    for (size_t i = 0; i < BENCH_ITERS; ++i) {
        timespec start = clock_now();
        MPI_Barrier(MPI_COMM_WORLD);
        timespec end = clock_now();

        timespec lat = end - start;
        size_t n = i+1;
        avg_lat = ( avg_lat * i / n ) + (to_double(lat) / n);
    }

    timespec end_time = clock_now();

    double total_avg = 0;
    MPI_Reduce(&avg_lat, &total_avg, 1, MPI_DOUBLE, MPI_SUM, 0, MPI_COMM_WORLD);

    // Aggregate and report stats
    if (my_rank == 0) {
        timespec elapsed = end_time - start_time;
        double thrup = ((double) BENCH_ITERS) / to_double(elapsed);
        double mean = total_avg / (double) max_rank;
        printf("nodes=%d threads=%d count=%lu thrup=%e avg=%e\n",
            max_rank, num_thr, BENCH_ITERS, thrup, mean);
    }

    MPI_Barrier(MPI_COMM_WORLD);
    MPI_Finalize();
    return 0;
}
