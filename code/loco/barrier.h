/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#pragma once
#include <immintrin.h>
#include <pthread.h>

namespace loco {

class barrier : public channel {
	const size_t expected_remote;
    const int expected_local;
	sst_var<size_t> net_counts;
    //pthread_barrier_t local_bar;
    std::atomic<int> arrived_local = 0;
    const bool do_fence;

    void net_arrive() {
        if (do_fence) {
            ack_key acks (mgr());
            acks += mgr().fence();
            acks.wait();
        }

        // increment our count
        net_counts.store_mine(net_counts.mine() + 1);
        net_counts.push_broadcast();

        // wait for others
        bool waiting = true;
        while (waiting) {
            waiting = false;
            for (auto it = net_counts.cbegin(); it != net_counts.cend(); ++it) {
                if (it->second->load() < net_counts.mine()) {
                    waiting = true;
                    break;
                }
            }
            _mm_pause();
        }

        // no need to wait on completion of the post-fence write
    }

	public:
    void waiting() {
		// first, wait for everyone to leave the previous barrier invocation
        while ( arrived_local.load(std::memory_order_acquire) < 0 );

        // next, get our place in line
        int myval = arrived_local.fetch_add(1, std::memory_order_acq_rel);
        assert(myval >= 0 && myval < expected_local);

        // if we are the last to arrive, perform the net barrier
        if (myval == expected_local - 1) {
            net_arrive();

            // release other waiters
            arrived_local.store(-1*expected_local + 1, std::memory_order_release);
        } else {
            // otherwise, wait for the last arriver to release us
            while ( arrived_local.load(std::memory_order_acquire) > 0 );

            int v = arrived_local.fetch_add(1, std::memory_order_acq_rel);
            assert(v < 0 && v > -1*expected_local);
        }
    }

    barrier(channel* parent, std::string name, manager& cm,
        size_t exp_remote, unsigned exp_local = 1, bool df = true) :
            channel(parent, name, cm, channel::expect_num(exp_remote-1)),
            expected_remote(exp_remote), expected_local((int) exp_local),
            net_counts(this, cm), do_fence(df) 
    {
        if (!expected_local || !expected_remote) {
            throw std::runtime_error("Barrier expected count cannot be zero");
        }
        net_counts.store_mine(0);
        channel::join();
    }
    barrier(channel* parent, manager& cm, size_t exp_r, unsigned exp_l = 1) :
        barrier(parent, "bar", cm, exp_r, exp_l) {}
    barrier(std::string name, manager& cm, size_t exp_r, unsigned exp_l = 1) :
        barrier(NULL, name, cm, exp_r, exp_l) {}

    ~barrier() {}
};

} // namespace loco
