/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <string>
#include <map>
#include <iostream>
#include <vector>
#include <fstream>
#include <pthread.h>
#include <time.h>
#include <immintrin.h>
#include <limits>

#include "loco.h"
#include "node_info.h"
#include "barrier.h"
#include "timeops.h"

const unsigned long TEST_ITER = 1000000;
using namespace loco;
using std::to_string;

void leaf_pingpong (owned_var<unsigned long>& in_chan,
        owned_var<unsigned long>& out_chan, barrier& bar)
{
    out_chan.store(0);
    out_chan.push_broadcast();

    bar.waiting();
    for (unsigned long i = 0; i < TEST_ITER; ++i) {
        while (in_chan.load() == i) {};
        
        out_chan.store(i+1);
        out_chan.push_broadcast();
    }
}

struct rpp_param {
    pthread_barrier_t* local_bar;
    pthread_mutex_t* rma_lock;
    pthread_t thrid;
    barrier* net_bar;
    owned_var<unsigned long>* in_chan; 
    owned_var<unsigned long>* out_chan;

    rpp_param (uint32_t leaf_id, uint32_t root_id, manager& CM) :
            net_bar(new barrier("latbar_" + to_string(leaf_id), CM, 2)), 
            in_chan(new owned_var<unsigned long>("l2r_" + to_string(leaf_id),
                        leaf_id, CM, channel::expect_num(1))),
            out_chan(new owned_var<unsigned long>("r2l_" + to_string(leaf_id),
                        root_id, CM, channel::expect_num(1)))
    {}

    ~rpp_param() {
        delete net_bar;
        delete in_chan;
        delete out_chan;
    }
};

void* root_pingpong_thread (void* param_v) {
    rpp_param* args = (rpp_param*) param_v;
    
    timespec start, end;
    auto delta = new std::vector<timespec>;
    delta->reserve(TEST_ITER);
    
    args->out_chan->store(0);
    pthread_mutex_lock(args->rma_lock);
    args->out_chan->push_broadcast();
    pthread_mutex_unlock(args->rma_lock);

    pthread_barrier_wait(args->local_bar);
    args->net_bar->waiting();
    for (unsigned i = 0; i < TEST_ITER; ++i) {
        clock_gettime(CLOCK_MONOTONIC, &start);
        args->out_chan->store(i+1);
        pthread_mutex_lock(args->rma_lock);
        args->out_chan->push_broadcast();
        pthread_mutex_unlock(args->rma_lock);

        while (args->in_chan->load() == i) {}
        clock_gettime(CLOCK_MONOTONIC, &end);
 
        delta->push_back(end - start);
    }
    return (void*) delta;
}

void log_delta(const std::vector<timespec>& delta, std::string name) {
    name += ".log";
    std::ofstream outfile(name);

    for (auto& tm : delta) {
        assert(tm.tv_sec == 0);
        outfile << tm.tv_nsec << '\n';
    }
    outfile << std::flush;
}

void usage() {
    std::cout << "Usage: ./lat_tester <root | leaf> [<max node>]\n" << std::flush;
}
    
int main (int argc, char** argv) {
    bool am_root = false;
    if (argc < 2 || argc > 3) {
        usage();
        return 1;
    }

    if (std::strcmp(argv[1], "root") == 0) {
        am_root = true;
    } else if (std::strcmp(argv[1], "leaf") != 0) {
        usage();
        return 1;
    }

    unsigned max_node = 0;
    if (argc == 3) {
        max_node = strtoul(argv[2], NULL, 10);
        if (!max_node) {
            std::cout << "Invalid max node " << argv[2] << '\n';
            usage();
            return 1;
        }
    } else if (argc > 3) {
        usage();
        return 1;
    }

    // Setup network
    std::cout << "Linking..." << std::flush;
    std::map<uint32_t, std::string> node_addrs;
    uint32_t myid = read_node_info(node_addrs, max_node);
    
    manager CM (node_addrs, myid);

    if (!am_root) {
        barrier bar ("latbar_" + to_string(myid), CM, 2);
        owned_var<unsigned long> in_chan ("r2l_" + to_string(myid), 0,
                    CM, channel::expect_num(1));
        owned_var<unsigned long> out_chan ("l2r_" + to_string(myid), myid,
                    CM, channel::expect_num(1));
        
        CM.wait_for_ready();
        std::cout << "done.\nGathering measurements..." << std::flush;
        leaf_pingpong(in_chan, out_chan, bar);
        std::cout << "done.\n" << std::flush;
        return 0;
    } else { // root
        pthread_mutex_t rma_lock = PTHREAD_MUTEX_INITIALIZER;
        pthread_barrier_t local_bar;
        pthread_barrier_init(&local_bar, NULL, node_addrs.size());

        std::vector<rpp_param*> threads; 

        for (auto& node : node_addrs) {
            if (node.first == (uint32_t) myid) continue;
            
            threads.push_back(new rpp_param(node.first, myid, CM));
            threads.back()->local_bar = &local_bar;
            threads.back()->rma_lock = &rma_lock;
        }

        CM.wait_for_ready();
        std::cout << "done.\nGathering measurements..." << std::flush;

        for (auto thread : threads) {
            int s = pthread_create(&thread->thrid, NULL, root_pingpong_thread, (void*) thread);
            if (s != 0) throw std::runtime_error("Failed creating thread!");
        }

        pthread_barrier_wait(&local_bar);
        
        for (auto thread : threads) {
            void* delta_v;
            int s = pthread_join(thread->thrid, &delta_v);
            auto delta = (std::vector<timespec>*) delta_v;
            log_delta(*delta, "root");
            delete delta;
            delete thread;
        }
        std::cout << "done.\n";
        return 0;
    }
}
