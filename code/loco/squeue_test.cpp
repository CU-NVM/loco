/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <iostream>

#include "squeue.h"
#include "barrier.h"
#include "node_info.h"

using namespace std;

/* <slots per node> <node count> */

void usage(char** argv) {
    cout << "Usage: " << argv[0] << " <slots per node> <access count> <node count>\n";
}

int main (int argc, char** argv) {
    if (argc != 4) {
        cout << "Wrong number of arguments\n";
        usage(argv);
        return 1;
    }

    unsigned long slots_per_node = strtoul(argv[1], NULL, 0);
    if (!slots_per_node) {
        cout << "Invalid slot count '" << argv[1] << "'\n";
        usage(argv);
        return 1;
    }

    unsigned long num_access = strtoul(argv[2], NULL, 0);
    if (!num_access) {
        cout << "Invalid access count '" << argv[2] << "'\n";
        usage(argv);
        return 1;
    }

    unsigned long node_count = strtoul(argv[3], NULL, 0);
    if (!node_count) {
        cout << "Invalid node count '" << argv[3] << "'\n";
        usage(argv);
        return 1;
    }

    cout << "Linking..." << flush;
    map<uint32_t, string> peers;
    uint32_t my_id = read_node_info(peers, node_count);
    if (peers.size() != node_count) {
        throw std::runtime_error("Fewer nodes exist than requested");
    }
    uint32_t prev = UINT_MAX;
    for (auto& kv : peers) {
        if (kv.first != prev+1) {
            throw std::runtime_error("Node IDs must be contiguous");
        }
        ++prev;
    }

    size_t total_slots = node_count * slots_per_node;

    loco::manager cm (peers, my_id);
    loco::barrier bar ("bar", cm, node_count);
    loco::squeue<uint64_t> queue("queue", cm, node_count, total_slots);

    cm.wait_for_ready();
    bar.waiting();

    cout << "done.\nTesting..." << flush;
    timespec test_start = clock_now();

    for (size_t i = 0; i < num_access; ++i) {
        uint64_t in_v = 42;
        queue.push(&in_v);

        uint64_t out_v = queue.pop();
        if (out_v != 42) {
            throw std::runtime_error("Incorrect pop value");
        }
    }

    timespec test_lat = clock_now() - test_start;
    double thrup = (double) (num_access * node_count * 2) / to_double(test_lat);
    bar.waiting();

    cout << "done.\nThroughput: " << thrup << " ops/sec" << endl;
    return 0;
}

    
