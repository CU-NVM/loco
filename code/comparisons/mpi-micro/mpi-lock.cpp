/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <iostream>
#include <vector>
#include <cstdint>
#include <array>
#include <stdio.h>
#include <random>

#include <mpi.h>
#include "timeops.h"

using namespace std;

constexpr double TEST_DURATION = 20.0;
constexpr size_t DEFAULT_SEED = 0xfedcba9876543210;

struct alignas(64) data_t {
    static constexpr size_t BYTE_LEN = 64;
    static_assert(BYTE_LEN < 256);
    
    private:
    std::array<unsigned char, BYTE_LEN> bytes;

    public:
    data_t () {
        for (unsigned char i = 0; i < BYTE_LEN; ++i) {
            bytes[i] = i;
        }
    }

    void clear() {
        bytes.fill(0);
    }
    
    void increment() {
        unsigned char ival = bytes[0] + 1;
        for (size_t i = 0; i < BYTE_LEN; ++i, ++ival) {
            bytes[i] = ival;
        }
    }
        
    void verify() const {
        unsigned char ival = bytes[0] + 1;
        for (size_t i = 1; i < BYTE_LEN; ++i, ++ival) {
            if (bytes[i] != ival) {
                throw std::runtime_error("Data verification failed");
            }
        }
    }

    void compare(unsigned char ival) const {
        if (bytes[0] != ival) {
            string what = "Final value mismatch: got ";
            what += to_string(bytes[0]);
            what += " expected ";
            what += to_string(ival);
            throw runtime_error(what);
        }
    }
};

int main (int argc, char** argv) {    
    if (argc != 2) {
        printf("Usage: %s <lock count>\n", argv[0]);
        return 1;
    }

    size_t lock_count = strtoul(argv[1], NULL, 10);
    if (!lock_count) {
        printf("Invalid lock count '%s'\n", argv[1]);
        return 1;
    }

    int my_rank, num_ranks, num_thr;
    MPI_Init(NULL, NULL);

    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &num_ranks);

    MPI_Comm local_comm;
    MPI_Comm_split_type(MPI_COMM_WORLD, MPI_COMM_TYPE_SHARED,
        my_rank, MPI_INFO_NULL, &local_comm);
    MPI_Comm_size(local_comm, &num_thr);

    // Create windows - 1 lock per rank per window
    size_t win_count = lock_count / num_ranks + ((lock_count % num_ranks) ? 1 : 0);
    std::vector<MPI_Win> windows(win_count);
    std::vector<data_t*> lbuf (win_count);
    for (size_t w = 0; w < win_count; ++w) {
        MPI_Barrier(MPI_COMM_WORLD);
        MPI_Win_allocate(data_t::BYTE_LEN, 1, MPI_INFO_NULL, MPI_COMM_WORLD,
            (void*) &lbuf[w], &windows[w]);
        new (lbuf[w]) data_t();
    }

    // recv buffer
    data_t* rbuf;
    MPI_Alloc_mem(sizeof(data_t), MPI_INFO_NULL, (void*) &rbuf);

    // rng
    std::mt19937 rng(DEFAULT_SEED + my_rank);
    std::uniform_int_distribution<int> dist(0, lock_count-1);

    MPI_Request req;
    /*MPI_Group world_group;
    MPI_Comm_Group(MPI_COMM_WORLD, &world_group);
    MPI_Group local_group;
    MPI_Comm_Group(p.local_comm, &local_group);*/

    size_t count = 0;

    // at each iteration: lock,read,verify,increment,write,unlock
    // everyone's data except our own
    MPI_Barrier(MPI_COMM_WORLD);
    timespec done_time = clock_now() + to_timespec(TEST_DURATION);
    while (clock_now() < done_time) {        
        // lock index
        int l = dist(rng);        
        // window index
        int w = l / num_ranks;
        // window rank
        int r = l % num_ranks;
        // TODO: optimize node-local?
        //int t; 
        //MPI_Group_translate_ranks(world_group, 1, &r, local_group, &t);

        // lock
        MPI_Win_lock(MPI_LOCK_EXCLUSIVE, r, 0, windows[w]);
        
        // read (if remote)
        data_t* target;
        if (r == my_rank) {
            target = lbuf[w];
        } else {
            MPI_Rget((void*) rbuf, data_t::BYTE_LEN, MPI_BYTE, r, 
                0, data_t::BYTE_LEN, MPI_BYTE, windows[w], &req);
            MPI_Wait(&req, MPI_STATUS_IGNORE);
            target = rbuf;
        }

        // verify & increment
        target->verify();
        target->increment();

        // write (if remote)
        if (r != my_rank) {
            MPI_Rput((void*) rbuf, data_t::BYTE_LEN, MPI_BYTE,
                r, 0, data_t::BYTE_LEN, MPI_BYTE, windows[w], &req);
            MPI_Wait(&req, MPI_STATUS_IGNORE);
        }

        // unlock
        MPI_Win_unlock(r, windows[w]);
        ++count;
    }

    MPI_Barrier(MPI_COMM_WORLD);

    // aggregate & report stats at node 0
    size_t total = 0;
    MPI_Reduce(&count, (void*) &total, 1, MPI_UINT64_T,
        MPI_SUM, 0, MPI_COMM_WORLD);

    if (my_rank == 0) {
        double thrup = ((double) total) / TEST_DURATION;
        
        printf("nodes=%d count=%lu thrup=%e\n", 
            num_ranks, total, thrup);
    }
    
    MPI_Barrier(MPI_COMM_WORLD);
    MPI_Finalize();
    return 0;
}
   
