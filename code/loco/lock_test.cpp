/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "loco.h"
#include "barrier.h"
#include "node_info.h"
#include "ticket_lock.h"

using namespace loco;
using namespace std;

void lock_test_thread (unsigned long count_per_thread, ticket_lock* tlock, atomic_var* counter) {
	for (unsigned long i = 0; i < count_per_thread; ++i) {
        tlock->lock();
		uint64_t iv = counter->load();
		counter->store(iv + 1);
        DPRINTF("Counter %zu -> %zu", iv, iv+1);
		tlock->unlock();
	}
}

int main(int argc, char** argv) {
	uint32_t max_node = 0;
	if (argc == 4) {
		max_node = strtoul(argv[3], NULL, 10);
		if (max_node == 0) {
			std::cout << "Invalid max node value " << argv[3] << '\n';
			return 1;
		}
	} else if (argc > 4 || argc < 2) {
		std::cout << "Usage: " << argv[0] << " <num threads> <per thread count> [<max node>]" << '\n';
		return 1;
	}

    unsigned long num_thr = strtoul(argv[1], NULL, 10);
    if (num_thr == 0) {
        std::cout << "Invalid thread count " << argv[2] << '\n';
        return 1;
    }
    unsigned long count_per_thr = strtoul(argv[2], NULL, 10);
    if (count_per_thr == 0) {
        std::cout << "Invalid count value " << argv[2] << '\n';
        return 1;
    }

	std::cout << "Linking..." << std::flush;
	srand(time(NULL));
	uint32_t num_nodes, node_id;
	map<uint32_t, string> ip_addrs;

	node_id = read_node_info(ip_addrs, max_node);

	manager cm(ip_addrs, node_id);

    channel::expect_info ready_cond = channel::expect_num(ip_addrs.size() - 1);
    ticket_lock tlock("tlock", 0, cm, ready_cond);
    barrier sst_bar("bar", cm, ip_addrs.size());
	atomic_var counter("counter", 0, cm, 0, ready_cond);

	cm.wait_for_ready();
	std::cout << "done.\nCounting..." << std::flush;

    std::vector<std::thread> test_thrs;
    while (test_thrs.size() < num_thr) {
        test_thrs.emplace_back(lock_test_thread, count_per_thr, &tlock, &counter);
    }

    for (std::thread& thr : test_thrs) {
        thr.join();
    }

    sst_bar.waiting();
    uint64_t final_value = counter.load();
    // Extra barrier ensures the host does not exit before everyone gets the final value
    sst_bar.waiting();

	std::cout << "done.\nFinal counter value: " << final_value << '\n';

	return 0;
}
