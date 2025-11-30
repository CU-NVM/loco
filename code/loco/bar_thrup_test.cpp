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

constexpr size_t BENCH_ITERS = 1000000;

void bench_thread (loco::barrier* bar, std::atomic<size_t>* done_count,
        pthread_barrier_t* local_bar, double* my_avg) 
{
    double avg_lat = 0.0;
    pthread_barrier_wait(local_bar);

    for (size_t i = 0; i < BENCH_ITERS; ++i) {
        timespec start = clock_now();
        bar->waiting();
        timespec end = clock_now();

        timespec lat = end - start;
        size_t n = i+1;
        avg_lat = ( avg_lat * i / n ) + (to_double(lat) / n);
    }
    done_count->fetch_add(1);
    *my_avg = avg_lat;
}

int main (int argc, char** argv) {
    if (argc != 4) {
        printf("Usage: %s <node count> <thread count> <use_fence_bool>\n", argv[0]);
        return 1;
    }

    size_t num_nodes = strtoul(argv[1], NULL, 10);
    if (!num_nodes) {
        printf("Invalid node count: '%s'\n", argv[1]);
        return 1;
    }

    size_t num_thr = strtoul(argv[2], NULL, 10);
    if (!num_thr) {
        printf("Invalid thread count: '%s'\n", argv[2]);
        return 1;
    }

    size_t do_fence = strtoul(argv[3], NULL, 10); // >= 1 : true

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
    barrier bar (NULL, "bar", cm, num_nodes, num_thr, do_fence);
    barrier test_bar (NULL, "test_bar", cm, num_nodes, 1);
    sst_var<double> node_avg ("node_avg", cm, channel::expect_num(num_nodes-1));

    cm.wait_for_ready();
    //printf("done.\nRunning test...");
    fflush(stdout);

    // launch threads
    std::vector<thread> threads;
    std::vector<double> thread_avg (num_thr);
    std::atomic<size_t> done_count = 0;
    pthread_barrier_t local_bar;
    pthread_barrier_init(&local_bar, NULL, num_thr+1);

    while (threads.size() < num_thr) {
        threads.emplace_back(bench_thread, &bar, 
            &done_count, &local_bar, &thread_avg[threads.size()]);
    }
    test_bar.waiting();
    pthread_barrier_wait(&local_bar);
    timespec start_time = clock_now();

    while (done_count.load() < num_thr);

    timespec end_time = clock_now();

    for (auto& t : threads) {
        t.join();
    }
    test_bar.waiting();
    printf("done.\n");

    double tlocal_avg = accumulate(thread_avg.begin(), thread_avg.end(), 0.0);
    double local_avg = tlocal_avg / (double) num_thr;
    node_avg.store_mine(local_avg);
    if (my_id != 0) node_avg.push(0);

    test_bar.waiting();

    if (my_id == 0) {
        timespec elapsed = end_time - start_time;
        double thrup = ((double) BENCH_ITERS) / to_double(elapsed);

        double total_avg = 0.0;
        for (auto it = node_avg.cbegin(); it != node_avg.cend(); ++it) {
            total_avg += it->second->load();
        }
        double mean = total_avg / (double) num_nodes;

        printf("nodes=%lu threads=%lu count=%lu thrup=%e avg=%e\n",
            num_nodes, num_thr, BENCH_ITERS, thrup, mean);
    }

    test_bar.waiting();
    return 0;
}
