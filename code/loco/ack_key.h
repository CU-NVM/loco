#pragma once
/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <atomic>
#include <thread>
#include <optional>
#include <vector>
#include <algorithm>
#include <memory>
#include <mutex>
#include <cassert>
#include <utility>
#include <exception>
#include <sys/uio.h>
#include <infiniband/verbs.h>
#include <unordered_set>

#include <immintrin.h>
#include "uset.h"

namespace loco {

// a single wrid_set / ack_key can only hold wrids within
// this range, in either direction, of the first wrid inserted
static constexpr uint64_t MAX_WR_ACK_RANGE = 512;
using wrid_t = uint64_t;
using wrid_set = ::xuset<wrid_t, MAX_WR_ACK_RANGE, false>; 

class ack_key;
class PollingData;
class manager;

class ack_key {
    bool based = false;
    manager* cm;

    protected:
    /* The atomicity of the xuset / uset here is complicated.
     * The underlying uset needs to be atomic (since after registration,
     * the waiter side does not take a lock to check its contents),
     * but the 'base' member in the xuset need NOT be atomic, since
     * a) the waiter side is the only one that writes to it, under the
     *  wrid_slot lock
     * b) the cq side always accesses it under the wrid_slot lock as well
     * c) the waiter side does not access it after initialization anyway,
     *    since it just checks whether the underlying uset is empty.
     */
    xuset<uint64_t, MAX_WR_ACK_RANGE, true, false> set;
    friend PollingData;

    void mark_wrid_done (uint64_t wrid) {
        assert(set.contains(wrid));
        set.remove(wrid);
    }

    void insert_wrid(uint64_t wrid) {
        if (!based) {
            set.set_base(wrid);
            based = true;
        // handle out-of-range wrids, maybe
        // TODO: do this properly
        } else if (wrid > set.get_max()) {
            // if the set is empty, just silently rebase.
            // this covers most of the cases caused by
            // scheduling jitter
            if (set.empty()) {
                set.clear();
                set.set_base(wrid);
            } else {
                std::string what = "Inserted wrid ";
                what += std::to_string(wrid);
                what += " is out of range for ack_key with base wrid ";
                what += std::to_string(set.get_base());
                throw std::runtime_error(what);
            }
        }
        set.insert(wrid);
    }

    public:
    ack_key(manager& m) : cm (&m) {}
    ack_key(ack_key&) = delete;
    ack_key(ack_key&&) = default;
    
    bool is_done () const {
        return set.empty();
    }
       
    void wait () const {
        while (!is_done()) _mm_pause();
    }

    void wait_complete() {
        wait();
        reset();
    }

    static bool ack_key_done (ack_key* self) {
        return self->is_done();
    }

    void reset() {
        assert(set.empty());
        based = false;
        set.clear();
    }

    void operator+=(wrid_set wrids);

    // a pointer to the ack_key for each WR lives in poll_utils until the WR is done
    ~ack_key() {
        if (!std::uncaught_exceptions()) {
            assert(is_done() && "Cannot destroy ack key before it is done!");
        }
    }
};

} // namespace loco

