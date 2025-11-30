/*
*
* (c) 2024 Regents of the University of Colorado
*
*/
#include <iostream>
#include <thread>
#include <sstream>

#include "loco.h"
#include "barrier.h"
#include "node_info.h"

constexpr uint64_t ITER_COUNT = 10000000;
constexpr size_t THREAD_COUNT = 8;

using namespace std;
using namespace loco;

/*
 * Each test thread broadcasts the current index value on its SST,
 * performs a barrier, checks that all rows in all SSTs match the index,
 * performs another barrier, and increments the index and repeats.
 *
 * Indices should always match if the barrier works.
 */

using sst_vec = std::vector<sst_var<uint64_t>*>;
using sst_copy_vec = std::vector<std::pair<uint32_t, uint64_t>>;

void bar_test_thread(barrier* bar, sst_vec* all_sst_ptr, size_t my_l) 
{
    sst_vec& all_sst = *all_sst_ptr; 

    std::vector<sst_copy_vec> sst_copies (THREAD_COUNT);
    for (auto& copy : sst_copies) {
        copy.reserve(all_sst[0]->size());
    }

    sst_var<uint64_t>& my_sst = *all_sst[my_l];

    for (size_t i = 0; i < ITER_COUNT; ++i) {
        // update our SST
        my_sst.store_mine(i);
        my_sst.push_broadcast();
        bar->waiting();

        // read all SSTs
        for (size_t l = 0; l < all_sst.size(); ++l) {
            all_sst[l]->copy_into(sst_copies[l]);
        }

        // check that all SSTs match
        for (size_t l = 0; l < all_sst.size(); ++l) {
            for (auto& id_val : sst_copies[l]) {
                if (id_val.second != i) {
                    stringstream sstr;
                    sstr << "TEST FAIL: expected " << i << " got " 
                         << id_val.second << " peer=" << id_val.first
                         << " thread=" << l;
                    throw std::runtime_error(sstr.str()); 
                }
            }
        }

        bar->waiting();
    }
}
    

int main () {
    
    map<uint32_t, string> hosts;
    uint32_t my_id = read_node_info(hosts, 0);
    size_t num_nodes = hosts.size();

    cout << "Linking..." << std::flush;

    manager cm (hosts, my_id);

    barrier bar("bar", cm, num_nodes, THREAD_COUNT);
    std::vector<sst_var<uint64_t>*> all_sst;
    string name;

    while (all_sst.size() < THREAD_COUNT) {
        name = "sst" + to_string(all_sst.size());
        all_sst.push_back(
            new sst_var<uint64_t> (name, cm, channel::expect_num(num_nodes-1))
        );
    }

    cm.wait_for_ready();

    cout << "done.\nRunning test..." << std::flush;
    
    // start threads
    vector<thread> test_threads;
    while (test_threads.size() < THREAD_COUNT) {
        test_threads.emplace_back(bar_test_thread,
            &bar, &all_sst, test_threads.size());
    }

    // wait for threads
    for (std::thread& thr: test_threads) {
        thr.join();
    }

    cout << "done.\nTEST SUCCESS" << std::endl;
    return 0;
}

                

