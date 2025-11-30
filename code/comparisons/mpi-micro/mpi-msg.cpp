/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <mpi.h>
#include <stdexcept>
#include <thread>
#include <cstdio>
#include <climits>
#include <queue>
#include <unordered_map>
#include <mutex>
#include <cassert>
#include <cstring>
#include <unistd.h>

#include "timeops.h"

using namespace std;

static constexpr double BENCH_DURATION = 20.0;
static constexpr size_t MSG_BYTES = 64;
static constexpr size_t BUF_PER_PEER = 32;

struct bench_param {
    size_t batch_sz;
    int num_ranks;
};

size_t send_thread (bench_param p) {
    uint8_t* send_bufs = (uint8_t*) malloc(MSG_BYTES * p.batch_sz);
    MPI_Request* send_reqs = (MPI_Request*) 
        malloc(sizeof(MPI_Request) * p.batch_sz);
    memset((void*) send_reqs, 0, sizeof(MPI_Request) * p.batch_sz);
    size_t count = 0;

    MPI_Barrier(MPI_COMM_WORLD);
    timespec done_time = clock_now() + to_timespec(BENCH_DURATION);

    do {
        for (size_t m = 0; m < p.batch_sz; ++m) {
            int flag = 0;
            if (!send_reqs[m]) {
                flag = 1;
            } else {
                MPI_Test(&send_reqs[m], &flag, MPI_STATUS_IGNORE);
            }
            if (flag) { // buffer ready to send again
                uint8_t* buf = &send_bufs[m*MSG_BYTES];
                *(uint64_t*) buf = 42;

                MPI_Ibcast((void*) buf, MSG_BYTES, MPI_BYTE, 0,
                    MPI_COMM_WORLD, &send_reqs[m]);
                
                ++count;
            }
        }
    } while (clock_now() < done_time);

    return count;
}

void recv_thread (bench_param p) {
    size_t num_bufs = p.batch_sz * BUF_PER_PEER;
    uint8_t* recv_bufs = (uint8_t*) malloc(MSG_BYTES * num_bufs);
    MPI_Request* recv_reqs =
        (MPI_Request*) malloc(sizeof(MPI_Request) * num_bufs);

    // post initial recieve buffers
    for (int m = 0; m < num_bufs; ++m) {
        MPI_Ibcast((void*) &recv_bufs[m*MSG_BYTES], MSG_BYTES, MPI_BYTE,
            0, MPI_COMM_WORLD, &recv_reqs[m]);
    }

    MPI_Barrier(MPI_COMM_WORLD);
    timespec done_time = clock_now() + to_timespec(BENCH_DURATION);

    do {
        for (size_t m = 0; m < num_bufs; ++m) {
            int flag = 0;
            MPI_Test(&recv_reqs[m], &flag, MPI_STATUS_IGNORE);
            if (flag) { // got new msg
                assert(*((uint64_t*) &recv_bufs[m*MSG_BYTES]) == 42);

                // re-post recv buffer
                MPI_Ibcast((void*) &recv_bufs[m*MSG_BYTES], MSG_BYTES, MPI_BYTE,
                    0, MPI_COMM_WORLD, &recv_reqs[m]);
            }
        }
    } while (clock_now() < done_time);
}

int main (int argc, char** argv) {
    if (argc != 2) {
        printf("Usage: %s <batch size>\n", argv[0]);
        return 1;
    }

    size_t batch_sz = strtoul(argv[1], NULL, 10);
    if (!batch_sz) {
        printf("Invalid batch size '%s'\n", argv[0]);
        return 1;
    }

    MPI_Init(NULL, NULL);

    int my_rank;
    int num_ranks;

    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &num_ranks);

    /*if (my_rank == 0) {
        printf("Rank 0 PID=%d\n", getpid());
        getc(stdin);
    }*/
    
    bench_param p = {
        .batch_sz = batch_sz,
        .num_ranks = num_ranks
    };

    if (my_rank == 0) { // sender side
        size_t count = send_thread(p);
    
        double thrup = ((double) count) / BENCH_DURATION;
        printf("nodes=%d batch=%lu count=%lu thrup=%e\n",
            num_ranks, batch_sz, count, thrup);
    } else {
        recv_thread(p);
    }

    MPI_Barrier(MPI_COMM_WORLD);
    MPI_Finalize();
    return 0;
}
