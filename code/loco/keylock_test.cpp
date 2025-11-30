/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "loco.h"
#include "barrier.h"
#include "node_info.h"
//#include "key_lock.h"
//#include "array_lock.h"
#include "cas_array_lock.h"

using namespace loco;
using namespace std;

void lock_writer_thread (cas_array_lock* lock, std::vector<atomic_var*>* counters,
        pthread_barrier_t* local_bar, size_t count) 
{
    int s = pthread_barrier_wait(local_bar);
    assert(s == 0 || s == PTHREAD_BARRIER_SERIAL_THREAD);

    for (size_t n = 0; n < count; ++n) {
        for (size_t i = 0; i < counters->size(); ++i) {
            lock->lock(i);
            uint64_t v = counters->at(i)->load();
            counters->at(i)->store(v+1);
            lock->unlock(i);
            sleep_some(rand());
        }
    }
}

void lock_reader_thread (cas_array_lock* lock, std::vector<atomic_var*>* counters,
    pthread_barrier_t* local_bar, size_t count)
{
    int s = pthread_barrier_wait(local_bar);
    assert(s == 0 || s == PTHREAD_BARRIER_SERIAL_THREAD);

    for (size_t n = 0; n < count; ++n) {
        for (size_t i = 0; i < counters->size(); ++i) {
            lock->lock(i);
            uint64_t v1 = counters->at(i)->load();
            uint64_t v2 = counters->at(i)->load();
            if (v1 != v2) {
                throw std::runtime_error("Lock violation!");
            }
            lock->unlock(i);
            sleep_some(rand());
        }
    }
}

int main(int argc, char** argv) {
	uint32_t max_node = 0;
	if (argc == 5) {
		max_node = strtoul(argv[4], NULL, 10);
		if (max_node == 0) {
			std::cout << "Invalid max node value " << argv[4] << '\n';
			return 1;
		}
	} else if (argc > 5 || argc < 4) {
		std::cout << "Usage: " << argv[0] <<
        " <per key count> <number of keys> <number of threads> [<max node>]" << '\n';
		return 1;
	}

    unsigned long count_per_key = strtoul(argv[1], NULL, 10);
    if (count_per_key == 0) {
        std::cout << "Invalid count value " << argv[1] << '\n';
        return 1;
    }

    unsigned long num_keys = strtoul(argv[2], NULL, 10);
    if (num_keys == 0) {
        std::cout << "Invalid key count " << argv[2] << '\n';
        return 1;
    }

    unsigned long num_thr = strtoul(argv[3], NULL, 10);
    if (num_thr == 0) {
        std::cout << "Invalid thread count " << argv[3] << '\n';
        return 1;
    }

	std::cout << "Linking..." << std::flush;
	srand(time(NULL));
	uint32_t num_nodes, node_id;
	map<uint32_t, string> ip_addrs;

	node_id = read_node_info(ip_addrs, max_node);

	manager cm(ip_addrs, node_id);

    channel::expect_info ready_cond = channel::expect_num(ip_addrs.size() - 1);
    //key_lock lock("lock", cm, ready_cond);
    //array_lock lock(NULL, "lock", num_keys, ip_addrs.size(), num_thr+1, cm);
    cas_array_lock lock(NULL, "lock", num_keys, ip_addrs.size(), num_thr+1, cm);
    barrier sst_bar("bar", cm, ip_addrs.size());
    std::vector<atomic_var*> counters;
    for (size_t i = 0; i < num_keys; ++i) {
        atomic_var* v = new atomic_var("ctr" + std::to_string(i),
            i % ip_addrs.size(), cm, 0, ready_cond);
        counters.push_back(v);
    }
    pthread_barrier_t bar;
    // barrier sees num_thr, +1 for this thread, +1 for reader
    [[maybe_unused]] int s = 
        pthread_barrier_init(&bar, NULL, num_thr+2); 
    assert(s == 0);

    std::vector<std::thread> write_thrs;
    while (write_thrs.size() < num_thr) {
        write_thrs.emplace_back(lock_writer_thread, &lock, &counters,
            &bar, count_per_key);
    }
    std::thread read_thr (lock_reader_thread, &lock, &counters, &bar, count_per_key);

	cm.wait_for_ready();
	std::cout << "done.\nCounting..." << std::flush;

    s = pthread_barrier_wait(&bar);
    assert(s == 0 || s == PTHREAD_BARRIER_SERIAL_THREAD);

    for (std::thread& thr : write_thrs) {
        thr.join();
    }
    read_thr.join();

    sst_bar.waiting();
    std::vector<uint64_t> final_values;
    for (atomic_var* v : counters) {
        final_values.push_back(v->load());
    }
    // Second barrier ensures the host does not exit before everyone gets the final value
    sst_bar.waiting();

	std::cout << "done.\nFinal counter values:\n";
    for (size_t i = 0; i < final_values.size(); ++i) {
        std::cout << "[" << i << "]: " << final_values[i] << '\n';
    }

    for (atomic_var* v : counters) {
        delete v;
    }

	return 0;
}
