/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#ifndef _LOCO_KEY_LOCK_H_
#define _LOCO_KEY_LOCK_H_
#include "loco.h"
#include <shared_mutex>

namespace loco {

class key_lock : public channel {
    static constexpr size_t MAX_KEYS = 20;
    enum KeyStatus { KEY_NOT_HELD, KEY_HELD_EXCL, KEY_REQUESTED };
    
    class key_box {
        static constexpr size_t VALID_MASK = (1ul << MAX_KEYS) - 1;
        static_assert(MAX_KEYS * 2 <= 64, "Too many slots to fit in uint64");

        // the lowest MAX_KEYS bits of the header indicate whether a slot is valid,
        // and the next MAX_KEYS bits indicate whether we have yielded the slot
        uint64_t hdr;
        uint64_t keys[MAX_KEYS];

        public:
        uint64_t valid_bits () const volatile {
            return hdr & VALID_MASK;
        }

        uint64_t yield_bits () const volatile {
            return (hdr >> MAX_KEYS) & VALID_MASK;
        }

        bool has_yielded (uint64_t key, size_t idx) const volatile {
            assert(keys[idx] == key);
            uint64_t ybit = 1ul << idx;
            return (bool) (yield_bits() & ybit);
        }

        KeyStatus check_key (uint64_t key, size_t& idx) const volatile {
            uint64_t valid = valid_bits();
            for (size_t i = 0, m = 1; i < MAX_KEYS; ++i, m <<= 1) {
                if (!(valid & m)) continue;
                if (keys[i] == key) {
                    idx = i;
                    return KEY_HELD_EXCL;
                }
            }
            return KEY_NOT_HELD;
        }

        KeyStatus try_request_key(uint64_t key, size_t& idx) volatile {
            KeyStatus existing = check_key(key, idx);
            if (existing == KEY_HELD_EXCL) {
                // the key is already held locally, we can flat combine
                return existing;
            }

            size_t i = __builtin_ia32_tzcnt_u64(~hdr);
            if (i >= MAX_KEYS) {
                // no space to request another key
                return KEY_NOT_HELD;
            }

            idx = i;
            keys[idx] = key;
            uint64_t vbit = 1ul << idx;
            hdr |= vbit;
            std::atomic_thread_fence(std::memory_order_release);
            return KEY_REQUESTED;
        }

        void release(uint64_t key, size_t idx) volatile {
            assert(keys[idx] == key);
            uint64_t vbit = (1ul << idx);
            uint64_t ybit = vbit << MAX_KEYS;
            assert(hdr & vbit);
            assert(!(hdr & ybit));
            hdr &= ~vbit;
            std::atomic_thread_fence(std::memory_order_release);
        }

        void deassert(uint64_t key, size_t idx) volatile {
            assert(keys[idx] == key);
            uint64_t ybit = (1ul << (idx + MAX_KEYS));
            assert(!(hdr & ybit));
            hdr |= ybit;
            std::atomic_thread_fence(std::memory_order_release);
        }

        void reassert(uint64_t key, size_t idx) volatile {
            assert(keys[idx] == key);
            uint64_t ybit = (1ul << (idx + MAX_KEYS));
            assert(hdr & ybit);
            hdr &= ~ybit;
            std::atomic_thread_fence(std::memory_order_release);
        }
    };

    owned_region my_box;
    volatile key_box* my_keys;
    std::unordered_map<uint32_t, owned_region*> remote_boxes;

    mutable std::mutex local_lock;
    size_t key_refcnts[MAX_KEYS] = {0};
    std::array<bool, MAX_KEYS> slot_acq = {false};
    // these must be spinlocks, since the kvstore's use of them 
    // will trigger the deadlock detector on std::mutex
    std::mutex slot_locks[MAX_KEYS];
    std::condition_variable acq_cvs[MAX_KEYS];
    std::condition_variable rel_cv;

    static constexpr size_t MAX_FALLBACK_ACKS = 3;

    void acquire_wait (uint64_t key, size_t k_idx) { 
        assert(!my_keys->has_yielded(key, k_idx));
        DPRINTF("keylock: Trying to acquire key %lu", key);
        bool req_asserted = true;
        bool winner = true;
        bool conflict = false;
        /* Steps:
         * 0: (before this function) write the key request into your local set
         * 1: pull everyone's key sets
         * 2: check for those who have the same key in their set
         *  a: if no one else has it, you have acquired the key
         *  b: if a node with a lower ID has it, yield and spin until
                they release it, then un-yield and try again
         *  c: if only nodes with higher IDs have it, wait until
         *      they all yield, then you have acquired the key
         */
        do { 
            if (winner && !req_asserted) {
                DPRINTF("keylock: Reasserting key %lu", key);
                my_keys->reassert(key, k_idx);
                req_asserted = true;
            }
            
            // I yearn for an array fill initializer...
            alignas(ack_key) uint8_t ackbuf[sizeof(ack_key) * MAX_FALLBACK_ACKS];
            ack_key* acks = (ack_key*) ackbuf;
            for (size_t i = 0; i < MAX_FALLBACK_ACKS; ++i) {
                new (&acks[i]) ack_key (mgr());
            }
            wrid_set wrids[MAX_FALLBACK_ACKS];
            size_t wi = 0;
            for (auto& rb : remote_boxes) {
                wrid_set nwrids = rb.second->pull();
                assert(!nwrids.empty());
                wrid_t max = *(nwrids.end()--);
                if (!wrids[wi].empty()) {
                    wrid_t min = *wrids[wi].begin();
                    if (max - min >= MAX_WR_ACK_RANGE) {
                        ++wi;
                        assert(wi < MAX_FALLBACK_ACKS);
                    }
                }
                wrids[wi] |= nwrids;
            }
            for (size_t i = 0; i <= wi; ++i) {
                acks[i] += wrids[i];
            }
            local_lock.unlock();
            for (size_t i = 0; i <= wi; ++i) {
                acks[i].wait();
            }
            local_lock.lock();

            size_t rk_idx = MAX_KEYS;
            conflict = false;
            winner = true;
            for (auto& rb : remote_boxes) {
                if (rb.first == my_id) continue;
                volatile key_box* rcpy = (key_box*) rb.second->buffer();
                    
                KeyStatus stat = rcpy->check_key(key, rk_idx);

                if (stat == KEY_HELD_EXCL) {
                    // unconditional conflict/backoff with lower IDs
                    if (rb.first < my_id) {
                        conflict = true;
                        winner = false;
                        break;
                    // conflict with higher IDs only if they have not yielded
                    } else if (!rcpy->has_yielded(key, rk_idx)) {
                        conflict = true;
                    }
                }
            }

            if (!winner && req_asserted) {
                DPRINTF("keylock: Deasserting key %lu", key);
                my_keys->deassert(key, k_idx);
                req_asserted = false;
            }
        } while (conflict || !req_asserted);
        assert(!my_keys->has_yielded(key, k_idx));
        DPRINTF("keylock: Acquired key %lu", key);
    }
    protected:
    void on_join_request(uint32_t node_id, std::string_view args) override {
        owned_region* rbox = new owned_region(this,
            "box" + to_string(node_id), sizeof(key_box), node_id, mgr());
        auto emplit = remote_boxes.try_emplace(node_id, rbox);
        assert(emplit.second);
    }

    public:
    key_lock(channel* parent, std::string name, manager& cm, expect_info exp) :
            channel(parent, name, cm, exp),
            my_box(this, "box" + std::to_string(my_id), sizeof(key_box), my_id, cm)
    {
        my_keys = (key_box*) my_box.buffer();
        channel::join();
    } 

    key_lock(channel* parent, manager& cm) :
        key_lock(parent, "keylocks", cm, expect_inherit(parent)) {}

    key_lock(std::string name, manager& cm, expect_info exp) :
        key_lock(NULL, name, cm, exp) {}

    // The local_try parameter allows avoiding a block on the *first*
    // stage of lock acquisition, waiting for a slot. Once a slot is acquired
    // the wait must be blocking.
    size_t lock_key_global (uint64_t key, bool& local_try) {
        if (!local_try) DPRINTF("keylock: Requesting key %lu", key);
        std::unique_lock ulock(local_lock);

        bool need_retry;
        size_t k_idx = MAX_KEYS;
        KeyStatus stat = KEY_NOT_HELD;
        do {
            stat = my_keys->try_request_key(key, k_idx);
            need_retry = false;
            if (stat == KEY_NOT_HELD) {
                if (local_try) {
                    local_try = false;
                    return MAX_KEYS;
                } else {
                    DPRINTF("keylock: no slots available for key %lu, blocking", key);
                }

                rel_cv.wait(ulock);
                need_retry = true;
            }
        } while (need_retry);

        ++key_refcnts[k_idx];
        DPRINTF("keylock: Requested key %lu", key); 

        if (stat == KEY_REQUESTED) { // we are the requestor
            assert(!slot_acq[k_idx]);
            acquire_wait(key, k_idx);
            assert(!slot_acq[k_idx]);
        }

        if (stat == KEY_REQUESTED) { // we just acquired the key, as the requestor
            slot_acq[k_idx] = true;
            ulock.unlock();
            acq_cvs[k_idx].notify_all();
        } else if (stat == KEY_HELD_EXCL) {
            // the key has already been requested locally (maybe acquired)
            while (!slot_acq[k_idx]) { // wait for the key to be acquired
                acq_cvs[k_idx].wait(ulock);
            }
            // we should hold the lock globally at this point
            assert(key_refcnts[k_idx] > 0 && !my_keys->has_yielded(key, k_idx));
            ulock.unlock();
        }
        return k_idx;
    }

    // if it is possible for a thread to already hold the lock it is trying to
    // acquire, local and global acquisition should be split up
    bool try_lock_key_local(size_t k_idx) {
        assert(k_idx < MAX_KEYS);
        if (slot_locks[k_idx].try_lock()) {
            DPRINTF("keylock: Acquired key at idx %lu locally", k_idx);
            return true;
        } else return false;
    }
        
    void lock_key(uint64_t key) {
        bool local_try = false;
        size_t k_idx = lock_key_global(key, local_try);
        while (!try_lock_key_local(k_idx)) _mm_pause();
    }

    void unlock_key(uint64_t key) {
        DPRINTF("keylock: Releasing key %lu local", key);
        local_lock.lock();
        size_t k_idx = MAX_KEYS;
        KeyStatus stat = my_keys->check_key(key, k_idx);
        assert(stat == KEY_HELD_EXCL);
        slot_locks[k_idx].unlock(); 
        assert(key_refcnts[k_idx] > 0);
        bool net_released = false;
        if (--key_refcnts[k_idx] == 0) {
            DPRINTF("keylock: Releasing key %lu (idx %lu)", key, k_idx);
            slot_acq[k_idx] = false;
            my_keys->release(key, k_idx);
            net_released = true;
            assert(!my_keys->has_yielded(key, k_idx));
        }
        local_lock.unlock();

        if (net_released) {
            rel_cv.notify_all();
        }
    }

    // Check if a key has been requested
    bool key_reqd(uint64_t key) const {
        local_lock.lock();
        size_t dummy;
        KeyStatus stat = my_keys->check_key(key, dummy);
        local_lock.unlock();
        return stat == KEY_HELD_EXCL;
    }
};

} // namespace loco

#endif // _LOCO_KEY_LOCK_H_
