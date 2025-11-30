/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "loco.h"
#include <random>
#include <optional>
#include <climits>
#include <mutex>

#ifdef DEBUG_RDMA_LOCK
#include <iostream>
#define DEBUG_PUT(exp) std::cerr << exp
#define break_nondebug
#else
#define DEBUG_PUT(...)
#define break_nondebug break
#endif

namespace loco {

class mutex : public channel {
	// lock state type handles de/serialization
    struct ls_t {
		uint16_t flags;
		uint32_t epoch;
		uint32_t node_id; // we keep the type for compatibility, but only values up to USHRT_MAX

		uint64_t encode() {
			return (((uint64_t) flags) << 48) | (((uint64_t) node_id) << 32) | ((uint64_t) epoch);
		}
	
		void _assign(uint64_t z) {
			flags = (uint16_t) (z >> 48);
			node_id = (uint32_t) ((z >> 32) & USHRT_MAX);
			epoch = (uint32_t) (z & UINT_MAX);
		}

		ls_t (uint64_t z) {
			_assign(z);
		}	

		ls_t (uint16_t f, uint32_t e, uint32_t n) : 
			flags(f), epoch(e), node_id(n) {}
	};

    static constexpr uint16_t NO_FLAGS = 0x0;
    static constexpr uint16_t REQ_FLAG = 0x1;
    static constexpr uint16_t SPIN_FLAG = 0x2;
    static constexpr uint16_t GRANT_FLAG = 0x4;
	static constexpr uint16_t FWD_FLAG = 0x8; 
    static constexpr uint16_t ELECTOR_FLAG = 0x10;
    static constexpr uint16_t FLAG_MASK = 0x1f;

    // valid local flags for a node in the critical section
    static constexpr uint16_t ACQ_FLAG_MASK = (GRANT_FLAG);
    // valid local flags for a node not requesting the lock
    static constexpr uint16_t REL_FLAG_MASK = (FWD_FLAG);

#ifdef DEBUG_RDMA_LOCK
    void print_state_copy() {
        for (auto it = state_copy.cbegin(); it != state_copy.cend(); ++it) {
            ls_t rstate = it->second;
            assert(!(rstate.flags & ~FLAG_MASK));
            std::cerr << '\t' << it->first << '\t' << rstate.node_id << '\t' << rstate.epoch << '\t';
            if (rstate.flags & REQ_FLAG) std::cerr << "REQ ";
            if (rstate.flags & SPIN_FLAG) std::cerr << "SPIN ";
            if (rstate.flags & GRANT_FLAG) std::cerr << "GRANT ";
            if (rstate.flags & FWD_FLAG) std::cerr << "FWD ";
            if (rstate.flags & ELECTOR_FLAG) std::cerr << "ELECTOR ";
            if (rstate.flags == 0) std::cerr << "<no flags>";
            std::cerr << '\n';
        }
    }
#else
#define print_state_copy(...)
#endif

    sst_var<uint64_t> state;
    /* 
     * We get a stable copy of the state before performing each state's actions.
     * this is necessary because the current code makes two passes through the 
     * remote states in each step -- one to update the local epoch and one to perform
     * the main operations. The second expects the local epoch to be equal to the max visible.
     * This requirement could be removed with effort.
     * 
     * Also, debugging prints are only useful with stable copies.
     */
    std::vector<std::pair<uint32_t, uint64_t>> state_copy;
    std::vector<uint32_t> waiters;
    std::mutex local_mutex;
    std::optional<size_t> ln_idx; // our index into the state vector 

    void calc_ln_idx () {
        ln_idx = 0;
        while (state_copy[*ln_idx].first != my_id) *ln_idx += 1;
    }

    ls_t my_state() {
        assert(state_copy[*ln_idx].first == my_id);
        return state_copy[*ln_idx].second;
    }

    inline size_t my_random () {
        static std::minstd_rand rng;
        return rng();
    }

    /* 
     * To wrap epochs efficiently, we treat values < WRAP_WINDOW as greater than
     * values > UINT_MAX - WRAP_WINDOW. This is NOT robust to nodes
     * which do not request the lock for a long time. In particular,
     * if a node has an epoch value > WRAP_WINDOW and < WRAP_ABOVE
     * when a leading node wraps the counter, mis-sequencings will result and
     * likely lead to deadlock. We check for such nodes with check_wrap_valid()
     * whenever we wrap the local epoch.
     * 
     * WRAP_WINDOW is chosen to divide the 32-bit space approximately into
     * even thirds, because a zone is needed between WRAP_WINDOW and WRAP_ABOVE
     * (e.g. if WRAP_WINDOW == UINT_MAX / 2, then WRAP_WINDOW-1 > WRAP_WINDOW+1,
     * doesn't work). The middle zone could probably be smaller, though.
     */
    static constexpr uint32_t WRAP_WINDOW = 1431655766;
    static constexpr uint32_t WRAP_ABOVE = UINT_MAX - WRAP_WINDOW;
    static bool epoch_gt (uint32_t a, uint32_t b) {
        if (a > WRAP_ABOVE) {
            if (b < WRAP_WINDOW) {
                return false;
            } else {
                return a > b;
            }
        } else if (b > WRAP_ABOVE) {
            if (a < WRAP_WINDOW) {
                return true;
            } else return a > b;
        } else {
            return a > b;
        }
    } 

    void check_wrap_valid () {
        for (const auto& kv : state_copy) {
            ls_t st = kv.second;
            if (st.epoch > WRAP_WINDOW && st.epoch < WRAP_ABOVE)
                throw std::runtime_error("Node epoch is too old to wrap!");
        }
    }

    // set our local epoch ID to the most recent seen, and remove FWD info if updated
    inline bool update_epoch (ls_t& my_lstate) {
        bool update = false;
        DEBUG_PUT("Epoch update: " << my_lstate.epoch << " -> "); 
        for (auto it = state_copy.cbegin(); it != state_copy.cend(); ++it) {
            ls_t rstate = it->second;
            if (epoch_gt(rstate.epoch, my_lstate.epoch)) {
                if (my_lstate.epoch > rstate.epoch) check_wrap_valid();
                update = true;
                my_lstate.epoch = rstate.epoch;
            }
        }
        DEBUG_PUT(my_lstate.epoch << '\n');

        if (update) {
            my_lstate.flags &= ~FWD_FLAG;
            my_lstate.node_id = my_id;
        }

        return update;
    }

    bool zero_or_one_holders () {
        std::optional<uint32_t> holder_epoch;
        for (auto it = state_copy.begin(); it != state_copy.end(); ++it) {
            ls_t rstate = it->second;
            if (rstate.flags & GRANT_FLAG) {
                if (holder_epoch) {
                    if (rstate.epoch == *holder_epoch) {
                        return false; // two holders with the same epoch
                    } else if (rstate.epoch > *holder_epoch) {
                        holder_epoch = rstate.epoch;
                    }
                } else holder_epoch = rstate.epoch;
            }
        }
        return true;
    }

    void capture_state (unsigned rl = 0) {
        state.copy_into(state_copy);
        _mm_sfence();
        assert(zero_or_one_holders());
#ifdef DEBUG_RDMA_LOCK
        static unsigned rli = 0;
        if (!rl) {
            rli = 0;
            print_state_copy();
        } else if ((++rli % rl) == 0) {
            print_state_copy();
        }
#endif
    }
    
    // Scan the state copy and return an optional containing the ID of: a holder,
    // the target of a leading fwd, or an elector. empty optional means none of those
    // were found (lock became unheld)
    std::optional<uint32_t> check_spin_status() {
        std::optional<uint32_t> holder;
        ls_t lstate = my_state();
        for (auto it = state_copy.begin(); it != state_copy.end(); ++it) {
            ls_t rstate = it->second;
            if (epoch_gt(lstate.epoch, rstate.epoch)) continue;
            
            if (rstate.flags & GRANT_FLAG) {
                assert(!holder);
                assert(it->first != my_id);
                holder = it->first;
                break_nondebug;
            } else if (rstate.flags & FWD_FLAG) {
                assert(!holder);
                holder = rstate.node_id;
                break_nondebug;
            } else if (rstate.flags & ELECTOR_FLAG) {
                // if we see an elector flag here, we dropped out of an election
                // in the current epoch
                assert(it->first != my_id);
                return std::make_optional(it->first);
            }
        }

        return holder;
    }
    
    // Scan the state copy and count the number of electors in the current epoch.
    // Return an optional containing the ID of a holder or fwd, or the lowest ID
    // among observed electors, if it is less than ours. Return an empty optional
    // if we are the lowest elector, but other electors are still visible.
    std::optional<uint32_t> check_election_status() {
        std::optional<uint32_t> holder = my_id;
        unsigned num_electors = 0;
        ls_t lstate = my_state();

        for (auto it = state_copy.begin(); it != state_copy.end(); ++it) {
            ls_t rstate = it->second;
            
            // NB: electors can have an out-of-date epoch on first entry, so anyone with the flag
            // set is counted
            if (rstate.flags & ELECTOR_FLAG) {
                ++num_electors;
                if (it->first < holder.value()) holder = it->first;
            } else if (!epoch_gt(lstate.epoch, rstate.epoch) && 
                    rstate.flags & (GRANT_FLAG | FWD_FLAG))
            { // lock was acquired (and maybe, already released)
                assert(it->first != my_id);
                return std::make_optional(it->first);
            }
        }

        assert(num_electors > 0);
        if (holder.value() == my_id && num_electors > 1) {
            holder.reset(); // continue to wait
        }
        return holder;
    }
    
    /* set your local flag to indicate that you are requesting the lock,
       then see if you have a holder or leading fwd locally visible. 
       Return true if the lock is held, or false if an election is needed. */
    bool request() {
        // set our local state to indicate initial request
        DEBUG_PUT("\nState at REQ:\n");
        capture_state();
		ls_t lstate = my_state(); // preserve FWD information
        assert(!(lstate.flags & ~REL_FLAG_MASK));
        lstate.flags |= REQ_FLAG;
        update_epoch(lstate);
        state.store_mine(lstate.encode());
        state_copy[*ln_idx].second = lstate.encode();
       
        auto holder = check_spin_status();

        if (!holder) { // no holder, do an election
            /*
             * Sometimes, a new epoch can reach us via a node in the SPIN state
             * before the update from the holder arrives. In that case, it will
             * appear that the lock is unheld and we will enter the election state.
             * This is OK for lock safety, but inefficient if the holder hands
             * us the lock. 
             */
            state.store_mine(lstate.encode());
            return false;
        } else {
            assert(holder.value() != my_id);
            /* Either the lock is held, and the epoch is odd, or we see an elector somehow (???)
               and should go to spin anyway */
            assert((lstate.epoch % 2) ||
                (ls_t(state_copy[*holder].second).flags & ELECTOR_FLAG));
            return true;
        }
    }

    /* The election procedure. Set a local flag to indicate you are electing, then
       pull everyone else's state. If you see no holder and no other electors, you 
       take the lock (return true). If you see a holder or a (probable) elector with
       a lower ID, drop out of the election (return false). Otherwise, go around again.
    */
    bool elect() {
        std::optional<uint32_t> holder;
        DEBUG_PUT("\nEntry to SYNC:\n");
        capture_state();
        ls_t lstate = my_state();
        assert(!(lstate.flags & FWD_FLAG));
        update_epoch(lstate);
        lstate.flags |= ELECTOR_FLAG;
        lstate.flags &= ~SPIN_FLAG;
        state.store_mine(lstate.encode());
        _mm_sfence();
        while (!holder) {
            // pull everyone's local state and wait for it to arrive
            ack_key pull_ack;
            pull_ack += state.pull_all();
            pull_ack.wait();
            DEBUG_PUT("\nState after SYNC pull:\n");
            capture_state();
            if (update_epoch(lstate)) {
                state.store_mine(lstate.encode());
                state_copy[*ln_idx].second = lstate.encode(); // kludges on kludges
            }
            holder = check_election_status();
        }
        DEBUG_PUT("SYNC complete\n");
        
        return (holder.value() == my_id);
    }

    /* The local spin loop. Broadcast our request/transition into this state,
     * then block until a FWD in the current epoch points to us or the lock becomes
     * unheld.
     */
    bool spin() {
        // broadcast our request
        DEBUG_PUT("\nEntry to SPIN:\n");
        capture_state();
        ls_t lstate = my_state();
        lstate.flags &= ~ELECTOR_FLAG;
        lstate.flags |= SPIN_FLAG;
        state.store_mine(lstate.encode());
        _mm_sfence();
        state.push_broadcast();

        std::optional<uint32_t> holder;
        do {
            DEBUG_PUT("\nSPIN state:\n");
            capture_state(100); // rate-limit debug prints to every 100 iterations
            if (update_epoch(lstate)) {
                state.store_mine(lstate.encode());
                state_copy[*ln_idx].second = lstate.encode();
            }
            holder = check_spin_status();
        } while (holder && holder.value() != my_id);

        if (holder) {
           assert(holder.value() == my_id);
           return true; 
        } else {
            return false;
        }
    }

    // return a random visible waiter, or an empty optional if none visible
    std::optional<uint32_t> choose_new_holder () {
        waiters.clear();
        for (auto it = state.cbegin(); it != state.cend(); ++it) {
			ls_t lstate = it->second->load();
            if (lstate.flags & REQ_FLAG) waiters.push_back(it->first);
        }
        if (waiters.empty()) {
            DEBUG_PUT("Chose new holder UNHELD\n");
            return std::nullopt;
        } else {
            size_t ri = my_random() % waiters.size();
            DEBUG_PUT("Chose new holder " << waiters[ri] << '\n');
            return std::make_optional(waiters[ri]);
        }
    }

public:
    
    void lock () {
        // provide local mutual exclusion (the main algorithm does not) and a local acquire fence
        // even if local mutex is not needed, the acquire fence still is, along with a release at unlock
        local_mutex.lock();
        bool granted_self = false;
        if (!request()) granted_self = elect();

        while (!granted_self) {
            granted_self = spin();

            if (!granted_self) granted_self = elect();
        } 

        // broadcast our acquisition of the lock
        ls_t lstate = my_state();
        lstate.flags &= ~(REQ_FLAG | SPIN_FLAG | ELECTOR_FLAG);
        assert(!(lstate.flags & (GRANT_FLAG | FWD_FLAG)));
        assert(!update_epoch(lstate));
		if (lstate.epoch % 2) {
            lstate.epoch += 2;
            if (lstate.epoch == 1) check_wrap_valid();
        } else {
            // can't wrap here (2^n-1 is odd)
            lstate.epoch += 1;
        }
        DEBUG_PUT("New epoch (grant): " << lstate.epoch << '\n');
        lstate.flags |= GRANT_FLAG;
        lstate.node_id = my_id;
        state.store_mine(lstate.encode());
        _mm_sfence();
        state.push_broadcast();
    }

    void unlock () {
        release_fence();
        DEBUG_PUT("\nState at lock release:\n");
        capture_state();
        ls_t lstate = my_state();
        assert(!update_epoch(lstate));
        assert(!(lstate.flags & ~ACQ_FLAG_MASK));

        // choose the next holder
        auto nh_opt = choose_new_holder();
        lstate.flags &= ~GRANT_FLAG;
        if (nh_opt) {
			lstate.node_id = nh_opt.value();
			lstate.flags |= FWD_FLAG;
        } else { // no visible waiters
			lstate.node_id = my_id;
            ++lstate.epoch;
            if (lstate.epoch == 0) check_wrap_valid();
            DEBUG_PUT("New epoch (election): " << lstate.epoch << '\n'); 
		}
        
        // broadcast our release of the lock 
        state.store_mine(lstate.encode());
        _mm_sfence();
        state.push_broadcast();
        // see note re: fences in lock()
        local_mutex.unlock();
        DEBUG_PUT(std::flush);
    }

    mutex(channel* parent, std::string name, channel_manager& cm) : 
        channel(parent, name, cm), state(this, "state", cm), state_copy()
    {
		ls_t lstate (NO_FLAGS, 0, my_id);
        state.store_mine(lstate.encode());
        waiters.reserve(state.size());
    }
    mutex(channel* parent, channel_manager& cm) :
        mutex(parent, "lonk", cm) {}
    mutex(std::string name, channel_manager& cm) :
        mutex(NULL, name, cm) {}

protected:
    void on_join_request(uint32_t id, std::string& args) override {
        if (id > USHRT_MAX) throw std::runtime_error("At most 2^16 nodes can join one lock!");
    }

    void on_connect(uint32_t id) override {
        // we have to do this repeatedly, because it is not accurate until all channels have joined,
        // and there is no way to know when that is
        // TODO: move to on_ready/on_join_complete?
        capture_state();
        calc_ln_idx();
    }
};

} // namespace loco
