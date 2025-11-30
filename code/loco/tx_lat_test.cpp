/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <vector>
#include <cstdio>
#include <random>
#include <thread>
#include <pthread.h>

#include "loco.h"
#include "timeops.h"
#include "cas_array_lock.h"
#include "node_info.h"

using namespace std;
using namespace loco;

static constexpr size_t NUM_ACCOUNTS = 1024 * 1024 * 100;
static constexpr double TEST_DURATION = 20.0; // seconds
static constexpr size_t NUM_LOCKS_PERTHR = 341;
static constexpr size_t MAX_LOCKS_PERNODE = 8192;
static constexpr bool USE_DEVMEM = true;
static constexpr int64_t STARTING_BAL = 0;
static constexpr size_t MAX_TX_AMOUNT = 1000;
static constexpr size_t BASE_PRNG_SEED = 0xbeefbaebad;

static size_t num_nodes;
static size_t num_thr;
static size_t get_num_locks() {
    size_t v1 = num_nodes * num_thr * NUM_LOCKS_PERTHR;
    size_t v2 = num_nodes * MAX_LOCKS_PERNODE;
    return min(v1, v2);
}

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

static uint32_t my_id;
static inline wrid_set loco_amount_rw(shared_region* accts,
    mem_ref<int64_t>& lmem, uint32_t peer,
    size_t off, bool write, bool fence = false)
{
    if (peer == my_id) {
        int64_t* lval = (int64_t*) (accts->buffer() + off);
        if (write) {
            *lval = lmem.get();
        } else {
            lmem.set(*lval);
        }
        return wrid_set();
    } else {
        if (write) {
            return accts->push_external(lmem, off, peer, fence);
        } else {
            assert(!fence);
            return accts->pull_external(lmem, off, peer);
        }
    }
}

static inline void local_bar_wait(pthread_barrier_t* bar) {
    int s = pthread_barrier_wait(bar);
    if (s != 0 && s != PTHREAD_BARRIER_SERIAL_THREAD) {
        throw sys_error(s, "Error in pthread barrier");
    }
}

void tx_worker(size_t thr_id, manager* cm, pthread_barrier_t* local_bar, 
    shared_region* accts, cas_array_lock* locks, std::atomic<bool>* done,
    std::atomic<size_t>* ltotal) 
{
    txgen txg (my_id, thr_id);
    size_t num_locks = get_num_locks();

    ack_key s_ack (*cm);
    ack_key d_ack (*cm);
    mem_ref<int64_t> s_local (*cm);
    s_local.set_shared();
    mem_ref<int64_t> d_local (*cm);
    d_local.set_shared();
    local_bar_wait(local_bar);
    local_bar_wait(local_bar);

    size_t count = 0;
    while (!done->load(std::memory_order_acquire)) {
        tx_desc tx = txg.next();

        // peer index
        uint32_t s_peer = tx.src % num_nodes;
        uint32_t d_peer = tx.dest % num_nodes;

        // offset at peer
        size_t s_off = (tx.src / num_nodes) * sizeof(int64_t);
        size_t d_off = (tx.dest / num_nodes) * sizeof(int64_t);

        // lock index
        size_t s_lk = tx.src % num_locks;
        size_t d_lk = tx.dest % num_locks;

        /*printf("Node %u thr %lu tx %lu src %lu %u:%lu (%lu) dest %lu %u:%lu (%lu)\n", 
            my_id, thr_id, i, s_lk, s_peer, s_off, tx.src,
            d_lk, d_peer, d_off, tx.dest);
        fflush(stdout);*/

        // lock lower index, then higher (if they are different)
        if (s_lk == d_lk) {
            locks->lock(s_lk);
        } else if (s_lk < d_lk) {
            locks->lock(s_lk);
            locks->lock(d_lk);
        } else {
            locks->lock(d_lk);
            locks->lock(s_lk);
        }

        // get values
        s_ack += loco_amount_rw(accts, s_local, s_peer, s_off, false);
        d_ack += loco_amount_rw(accts, d_local, d_peer, d_off, false);
        s_ack.wait_complete();
        d_ack.wait_complete();

        // do tx
        s_local.get() -= tx.amount;
        d_local.get() += tx.amount;

        // put values
        // only fence after second write, unless the second write is local
        // (and therefore will not be fenced)
        bool fence_first = (d_peer == my_id);
        s_ack += loco_amount_rw(accts, s_local, s_peer, s_off, true, fence_first);
        d_ack += loco_amount_rw(accts, d_local, d_peer, d_off, true, true);
        s_ack.wait_complete();
        d_ack.wait_complete();
        
        // order does not matter at unlock
        if (s_lk == d_lk) {
            locks->unlock(s_lk);
        } else {
            locks->unlock(s_lk);
            locks->unlock(d_lk);
        }

        ++count;
    }

    ltotal->fetch_add(count);
}
    

using timevec = vector<timespec>;
int main(int argc, char** argv) {
    map <uint32_t, string> hosts;

    if (argc != 3) {
        printf("Usage: %s <node count> <thread count>\n", argv[0]);
        return 1;
    }

    unsigned long max_node = strtoul(argv[1], NULL, 10);
    if (!max_node) {
        printf("Invalid node count '%s'\n", argv[1]);
        return 1;
    }

    num_thr = strtoul(argv[2], NULL, 10);
    if (!num_thr) {
        printf("Invalid thread count '%s'\n", argv[2]);
        return 1;
    }

    my_id = read_node_info(hosts, max_node);
    num_nodes = hosts.size();
    if (num_nodes < max_node) {
        printf("Requested %lu nodes but only %lu present in host list\n",
            max_node, num_nodes);
    }

    printf("Linking...");
    fflush(stdout);

    pthread_barrier_t local_bar;
    int s = pthread_barrier_init(&local_bar, NULL, num_thr+1);
    if (s != 0) throw sys_error(s, "Error creating pthread barrier");

    manager cm(hosts, my_id);
    sst_var<size_t> totals ("totals", cm, channel::expect_num(num_nodes-1));
    barrier bar("bar", cm, num_nodes);

    // peer = a % num_nodes; idx = a / num_nodes; lock = a % num_locks
    size_t acct_per_peer = NUM_ACCOUNTS / num_nodes + 
        ((NUM_ACCOUNTS % num_nodes) ? 1 : 0);
    shared_region accts(NULL, "accts", acct_per_peer * sizeof(int64_t), cm,
        channel::expect_num(num_nodes-1));
    cas_array_lock locks (NULL, "locks", get_num_locks(),
        num_nodes, num_thr, cm, USE_DEVMEM);

    cm.wait_for_ready();

    printf("done.\nRunning test...");
    fflush(stdout);

    vector<thread> workers;
    atomic<bool> done = false;
    atomic<size_t> ltotal = 0;
    while (workers.size() < num_thr) {
        workers.emplace_back(tx_worker, workers.size(),
            &cm, &local_bar, &accts, &locks, &done, &ltotal);
    }

    // wait for all threads to be ready
    local_bar_wait(&local_bar);
    // arrive at the net barrier
    bar.waiting();
    // start local threads after the net barrier
    local_bar_wait(&local_bar);

    // sleep for test duration
    sleep_until(clock_now() + to_timespec(TEST_DURATION));
    
    // join threads
    done.store(true, std::memory_order_release);
    for (thread& thr : workers) {
        thr.join();
    }

    printf("done.\n");
    fflush(stdout);
    // arrive again at the net barrier after all threads are done
    bar.waiting();

    // aggregate stats
    totals.store_mine(ltotal.load());
    if (my_id != 0) {
        totals.push(0);
    }

    bar.waiting();
    
    // at node 0: aggregate and report stats, optionally dump balances
    if (my_id == 0) { 
        size_t t_total = 0;
        for (auto it = totals.cbegin(); it != totals.cend(); ++it) {
            t_total += it->second->load();
        }
        double thrup = ((double) t_total) / TEST_DURATION;
        printf("nodes=%lu threads=%lu count=%lu thrup=%e\n", 
            num_nodes, num_thr, t_total, thrup); 
    }

    bar.waiting();       
    return 0;
}
