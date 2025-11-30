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
#include <algorithm>

#include "loco.h"
#include "cas_array_lock.h"
#include "timeops.h"
#include "node_info.h"

using namespace std;
using namespace loco;

constexpr double BENCH_DURATION = 20.0; // seconds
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

struct bench_param {
    manager* cm;
    barrier* bar;
    shared_region* sr;
    cas_array_lock* locks;
    std::vector<size_t>* counts;

    std::atomic<bool>* done_flag;

    size_t my_thr;
    size_t num_thr;
    size_t lock_per_sr;
};

void bench_thread (bench_param p) {
    size_t lock_count = p.locks->num_locks();
    std::uniform_int_distribution<size_t> dist(0, lock_count-1);
    std::mt19937_64 gen(DEFAULT_SEED + p.cm->my_id*p.num_thr + p.my_thr); 

    mem_ref<data_t> lbuf(*p.cm);
    lbuf.set_shared();
    ack_key acks (*p.cm);
    data_t* target;
    size_t count = 0;

    p.bar->waiting();
    while (!p.done_flag->load()) {
        // lock index
        size_t l = dist(gen);
        // node index
        size_t n = l / p.lock_per_sr;
        // offset within node
        size_t off = (l % p.lock_per_sr) * data_t::BYTE_LEN;

        p.locks->lock(l);

        if (n != p.cm->my_id) {
            acks += p.sr->pull_external(lbuf, off, n);
            acks.wait();
            acks.reset();
            target = (data_t*) lbuf.ptr();
        } else {
            target = (data_t*) (p.sr->buffer() + off);
        }

        target->verify();
        target->increment();

        if (n != p.cm->my_id) {
            // push with fence
            acks += p.sr->push_external(lbuf, off, n, true);
            acks.wait();
            acks.reset();
        }

        p.locks->unlock(l);
        ++count;
    }
            
    p.bar->waiting();
    p.counts->at(p.my_thr) = count;
}

int main (int argc, char** argv) {
	map<uint32_t, string> ip_addrs;

    if (argc != 4) {
        cout << "Usage: " << argv[0]
            << " <node count> <thread count> <lock count>" << endl;
        return 1;
    }

    size_t num_nodes = strtoul(argv[1], NULL, 10);
    if (num_nodes == 0) {
        cout << "Invalid node count " << argv[1] << endl;
        return 1;
    }

    size_t num_thr = strtoul(argv[2], NULL, 10);
    if (num_thr == 0) {
        cout << "Invalid thread count " << argv[2] << endl;
        return 1;
    }

    size_t num_locks = strtoul(argv[3], NULL, 10);
    if (num_locks == 0) {
        cout << "Invalid lock count " << argv[3] << endl;
        return 1;
    }

	uint32_t my_id = read_node_info(ip_addrs, num_nodes);
    if (ip_addrs.size() != num_nodes) {
        cout << "Not enough nodes" << endl;
        return 1;
    }
    
    cout << "Linking..." << std::flush;

    manager cm (ip_addrs, my_id); 
    barrier bar1("bar1", cm, num_nodes, num_thr+1); 
    barrier bar2("bar2", cm, num_nodes, 1);
    sst_var<size_t> totals ("totals", cm, channel::expect_num(num_nodes-1));
    cas_array_lock locks(NULL, "locks", num_locks, num_nodes, num_thr, cm);

    std::vector<shared_region*> srs;
    size_t lock_per_sr = num_locks / num_nodes + ((num_locks % num_nodes) ? 1 : 0);
    size_t sr_size = lock_per_sr * data_t::BYTE_LEN;
    shared_region sr = shared_region(NULL, "sr", sr_size, cm,
        channel::expect_num(num_nodes-1));
    
    // initialize data structures
    data_t* lbufs = (data_t*) sr.buffer();
    for (size_t i = 0; i < lock_per_sr; ++i) {
        new (&lbufs[i]) data_t();
    }

    cm.wait_for_ready();

    // start threads
    std::vector<size_t> counts (num_thr);
    std::atomic<bool> done_flag = false;
    bench_param p = {
        .cm = &cm, .bar = &bar1, .sr = &sr, .locks = &locks, 
        .counts = &counts, .done_flag = &done_flag,
        .my_thr = 0, .num_thr = num_thr, .lock_per_sr = lock_per_sr
    };
    std::vector<std::thread> threads;
    while (threads.size() < num_thr) {
        threads.emplace_back(bench_thread, p);
        ++p.my_thr;
    }
    bar1.waiting();

    cout << "done.\nRunning test..." << std::flush;

    sleep_until(clock_now() + to_timespec(BENCH_DURATION));
    done_flag.store(true);
    bar1.waiting();

    for (auto& t : threads) {
        t.join();
    }

    cout << "done.\n";

    // aggregate results
    size_t total = std::accumulate(counts.begin(), counts.end(), 0);
    totals.store_mine(total);
    if (my_id != 0) {
        totals.push(0);
    }

    bar2.waiting();

    if (my_id == 0) {
        size_t t_total = 0;
        for (auto it = totals.cbegin(); it != totals.cend(); ++it) {
            t_total += it->second->load();
        }
        double thrup = ((double) t_total) / BENCH_DURATION;

        printf("count=%lu thrup=%f\n", t_total, thrup);
    }

    bar2.waiting();
    return 0;
}

