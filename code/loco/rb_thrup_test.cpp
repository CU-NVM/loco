/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "loco.h"
#include "node_info.h"
#include "timeops.h"
#include "pthread.h"

#include <thread>
#include <numeric>

using namespace std;
using namespace loco;

constexpr double BENCH_DURATION = 20.0;
constexpr size_t MSG_BYTES = 64;
constexpr size_t NUM_RB_SLOTS = 1024;

using idq_t = std::queue<std::pair<uint64_t, timespec>>;

struct bench_params {
    loco::ringbuffer* rb;
    loco::barrier* bar;
    size_t batch_sz;
    size_t num_nodes;
};

// thread to send broadcast messages at the root node
size_t send_thread (bench_params p) {
    assert(MSG_BYTES >= sizeof(uint64_t));
    size_t count = 0;

    uint8_t* msg_buf = (uint8_t*) malloc(MSG_BYTES * p.batch_sz);
    uint64_t* msg_slots = (uint64_t*) malloc(sizeof(uint64_t) * p.batch_sz);
    assert(msg_buf && msg_slots);
    for (size_t i = 0; i < p.batch_sz; ++i) msg_slots[i] = 0;

    p.bar->waiting();
    timespec done_time = clock_now() + to_timespec(BENCH_DURATION);

    do {
        for (size_t m = 0; m < p.batch_sz; ++m) {
            // start a new message if the old one was completed
            if (p.rb->slot_freed(msg_slots[m])) {
                uint8_t* buf = &msg_buf[m*MSG_BYTES];
                *(uint64_t*) buf = 42;
                p.rb->push_tail((void*) buf, MSG_BYTES, &msg_slots[m]);
                ++count;
            }
        }
        p.rb->sync();
    } while (clock_now() < done_time);

    p.bar->waiting();
    return count;
}

// thread to receive messages
void recv_thread (bench_params p) {
    ringbuffer::rb_sge out;

    p.bar->waiting();
    timespec done_time = clock_now() + to_timespec(BENCH_DURATION);

    do {
        std::vector <ringbuffer::rb_sge> tbfree;
        while (p.rb->read_head(out)) {
            assert(out.second == MSG_BYTES);
            assert(*(uint64_t*) out.first == 42);
            tbfree.push_back(out);
        }

        p.rb->free(tbfree);
    } while (clock_now() < done_time);

    p.bar->waiting();
}

int main (int argc, char** argv) {
    if (argc != 3) {
        printf("Usage: %s <node count> <batch size>\n", argv[0]);
        return 1;
    }

    size_t num_nodes = strtoul(argv[1], NULL, 10);
    if (!num_nodes) {
        printf("Invalid node count: '%s'\n", argv[1]);
        return 1;
    }

    size_t batch_sz = strtoul(argv[2], NULL, 10);
    if (!batch_sz) {
        printf("Invalid batch size: '%s'\n", argv[2]);
        return 1;
    }

    map<uint32_t, string> hosts;
    uint32_t my_id = read_node_info(hosts, num_nodes);
    if (hosts.size() != num_nodes) {
        printf("Node count does not match requested value: %zu != %zu\n",
            hosts.size(), num_nodes);
        return 1;
    }

    printf("Linking...");
    fflush(stdout);

    manager cm(hosts, my_id);
    barrier bar (NULL, "bar", cm, num_nodes);
    ringbuffer rb (NULL, "rb", 0, NUM_RB_SLOTS, false,
        cm, channel::expect_num(num_nodes-1));

    cm.wait_for_ready();
    printf("done.\nRunning test...");
    fflush(stdout);

    // run benchmark
    bench_params p {
        .rb = &rb,
        .bar = &bar,
        .batch_sz = batch_sz,
        .num_nodes = num_nodes
    };
    
    if (my_id == 0) { // server side
        size_t count = send_thread(p);

        double thrup = ((double) count) / BENCH_DURATION;
        printf("done.\nnodes=%lu batch=%lu count=%lu thrup=%e\n",
            num_nodes, batch_sz, count, thrup);
    } else { // client side
        recv_thread(p);
        printf("done.\n");
    }

    return 0;
}
