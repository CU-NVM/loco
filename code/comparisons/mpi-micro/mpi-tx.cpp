/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <iostream>
#include <cstdint>
#include <cstring>
#include <cstdio>
#include <random>
#include <fstream>
#include <vector>
#include <array>
#include <cassert>
#include <algorithm>
#include <unistd.h>

#include <mpi.h>

#include "timeops.h"

// empirically determined max val where
// OpenMPI/PML/UCX RoCE stack won't shit itself
static constexpr size_t NUM_WINDOWS = 341;

static constexpr size_t NUM_ACCOUNTS = 1024 * 1024 * 100;
static constexpr double TEST_DURATION = 20.0; // seconds
static constexpr int64_t STARTING_BAL = 0;
static constexpr size_t MAX_TX_AMOUNT = 1000;
static constexpr size_t BASE_PRNG_SEED = 0xbeefbaebad;

struct tx_desc {
    size_t src;
    size_t dest;
    int64_t amount;
};

class txgen {
    std::mt19937_64 prng;
    std::uniform_int_distribution<size_t> acct_dist;
    std::uniform_int_distribution<int64_t> amount_dist;

    public:
    txgen(uint32_t node_id, size_t thr_id) 
        : prng (BASE_PRNG_SEED * node_id + thr_id),
        acct_dist(0, NUM_ACCOUNTS-1), amount_dist(0, MAX_TX_AMOUNT) {}

    tx_desc next() {
        tx_desc desc;
        do {
            desc = {
                .src = acct_dist(prng),
                .dest = acct_dist(prng),
                .amount = amount_dist(prng)
            };
        } while (desc.src == desc.dest); // skip identical accounts
        return desc;
    }
};

static int my_rank;
using mpi_winmem_t = std::pair<MPI_Win, int64_t*>;

static inline MPI_Request* mpi_amount_rw (int64_t& local, int rank, MPI_Aint off,
    MPI_Request& req, mpi_winmem_t& winmem, const bool write) 
{
    if (rank == my_rank) {
        // off is in units of int64_t
        if (write) {
            winmem.second[off] = local;
        } else {
            local = winmem.second[off];
        }
        return NULL;
    } else {
        if (write) {
            MPI_Rput((void*) &local, sizeof(int64_t), MPI_BYTE, rank,
                off, sizeof(int64_t), MPI_BYTE, winmem.first, &req);
        } else {
            MPI_Rget((void*) &local, sizeof(int64_t), MPI_BYTE, rank,
                off, sizeof(int64_t), MPI_BYTE, winmem.first, &req);
        }
        return &req;
    }
}

int main (int argc, char** argv) {
    MPI_Init(NULL, NULL);

    int num_ranks;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &num_ranks);

    // sort ranks into nodes
    MPI_Comm intra_node;
    MPI_Comm_split_type(MPI_COMM_WORLD, MPI_COMM_TYPE_SHARED,
       my_rank, MPI_INFO_NULL, &intra_node);
    int num_thr, my_thr;
    MPI_Comm_size(intra_node, &num_thr);
    MPI_Comm_rank(intra_node, &my_thr);

    // assume equal slot count across nodes
    int my_node = my_rank / num_thr;
    txgen txg((size_t) my_node, (size_t) my_thr);

    if (argc > 1) { // debug mode
        std::printf("Rank %d PID %d\n", my_rank, getpid());
        std::fflush(stdout);
        if (my_rank == 0) getchar();
    }

    // create windows to hold account info.
    // for account n:
    // win=n/num_windows
    // rank= (n%num_windows)/num_nodes
    // off=(n%num_nodes)/accts_per_rank
    const size_t total_locks = num_ranks * NUM_WINDOWS;
    const size_t accts_per_lock = (NUM_ACCOUNTS / total_locks) 
        + ((NUM_ACCOUNTS % total_locks) ? 1 : 0);
    const size_t accts_per_window = accts_per_lock * num_ranks;
    std::array<mpi_winmem_t, NUM_WINDOWS> windows;

    /*std::printf("accounts=%lu windows=%lu ranks=%d threads=%d my_rank=%d "
           "my_node=%d my_thr=%d locks=%lu acct/lock=%lu acct/win=%lu\n",
           NUM_ACCOUNTS, NUM_WINDOWS, num_ranks, num_thr, my_rank,
           my_node, my_thr, total_locks, accts_per_lock, accts_per_window);
    std::fflush(stdout);*/
    
    // note that offsets are in units of int64_t
    for (auto& win : windows) {
        MPI_Barrier(MPI_COMM_WORLD); // todo: better way to construct many windows?
        MPI_Win_allocate(sizeof(int64_t) * accts_per_lock, sizeof(int64_t), 
            MPI_INFO_NULL, MPI_COMM_WORLD, (void*) &win.second, &win.first); 
        *win.second = STARTING_BAL;
    }

    // allocate local state
    struct {
        int64_t src;
        int64_t dest;
    }* abuf;
    MPI_Alloc_mem(2*sizeof(int64_t), MPI_INFO_NULL, (void*) &abuf);
    
    MPI_Request src_req, dest_req;
    MPI_Request* sreq = NULL;
    MPI_Request* dreq = NULL;

    // run test
    MPI_Barrier(MPI_COMM_WORLD);

    timespec test_end = clock_now() + to_timespec(TEST_DURATION);
    size_t count = 0;

    while (clock_now() < test_end) {
        tx_desc tx = txg.next();

        // window index
        size_t s_win = tx.src / accts_per_window;
        size_t d_win = tx.dest / accts_per_window;
        
        // window-relative offset
        size_t s_woff = tx.src % accts_per_window;
        size_t d_woff = tx.dest % accts_per_window;

        // rank index
        int s_rank = (int) (s_woff / accts_per_lock);
        int d_rank = (int) (d_woff / accts_per_lock);
    
        // rank-relative offset
        MPI_Aint s_off = (MPI_Aint) (s_woff % accts_per_lock);
        MPI_Aint d_off = (MPI_Aint) (d_woff % accts_per_lock);

        /*std::printf("Rank %d src %lu:%d:%ld (%lu) dest %lu:%d:%ld (%lu)\n",
            my_rank, s_win, s_rank, s_off, tx.src, 
            d_win, d_rank, d_off, tx.dest);
        std::fflush(stdout);*/

        if (s_win == d_win && s_rank == d_rank) {
            // src and dest are under the same lock
            MPI_Win_lock(MPI_LOCK_EXCLUSIVE, s_rank, 0, windows[s_win].first);
        } else if (tx.src < tx.dest)  { // lock lower index, then higher
            MPI_Win_lock(MPI_LOCK_EXCLUSIVE, s_rank, 0, windows[s_win].first);
            MPI_Win_lock(MPI_LOCK_EXCLUSIVE, d_rank, 0, windows[d_win].first);
        } else {
            MPI_Win_lock(MPI_LOCK_EXCLUSIVE, d_rank, 0, windows[d_win].first);
            MPI_Win_lock(MPI_LOCK_EXCLUSIVE, s_rank, 0, windows[s_win].first);
        }

        // get data
        sreq = mpi_amount_rw (abuf->src, s_rank, s_off, 
            src_req, windows[s_win], false);
        dreq = mpi_amount_rw (abuf->dest, d_rank, d_off,
            dest_req, windows[d_win], false);

        if (dreq) MPI_Wait(dreq, MPI_STATUS_IGNORE);
        if (sreq) MPI_Wait(sreq, MPI_STATUS_IGNORE);

        // do transaction
        abuf->src -= tx.amount;
        abuf->dest += tx.amount;

        // put data
        sreq = mpi_amount_rw (abuf->src, s_rank, s_off, 
            src_req, windows[s_win], true);
        dreq = mpi_amount_rw (abuf->dest, d_rank, d_off,
            dest_req, windows[d_win], true);

        if (dreq) MPI_Wait(dreq, MPI_STATUS_IGNORE);
        if (sreq) MPI_Wait(sreq, MPI_STATUS_IGNORE);

        // release order does not matter
        if (s_win == d_win && s_rank == d_rank) {
            // src and dest are under the same lock
            MPI_Win_unlock(s_rank, windows[s_win].first);
        } else {
            MPI_Win_unlock(s_rank, windows[s_win].first);
            MPI_Win_unlock(d_rank, windows[d_win].first);
        }
        
        ++count;
    }
    
    MPI_Barrier(MPI_COMM_WORLD);

    // aggregate & report stats at node 0
    size_t total = 0;
    MPI_Reduce(&count, (void*) &total, 1, MPI_UINT64_T,
        MPI_SUM, 0, MPI_COMM_WORLD);

    if (my_rank == 0) {
        assert(my_node == 0 && my_thr == 0);
        double thrup = ((double) total) / TEST_DURATION;
        
        printf("nodes=%d threads=%d count=%lu thrup=%e\n", 
            num_ranks / num_thr, num_thr, total, thrup);
    }

    MPI_Barrier(MPI_COMM_WORLD);
    MPI_Finalize();
    return 0;
}

