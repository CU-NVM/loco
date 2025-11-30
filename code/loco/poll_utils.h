/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#pragma once

#include <list>
#include <map>
#include <mutex>
#include <thread>
#include <vector>
#include <unordered_map>
#include <atomic>
#include <cassert>

#include <infiniband/verbs.h>

#include "ack_key.h"

namespace loco {

class PollingData {
    static constexpr size_t MAX_ACK_PER_WRID = 3;
    static constexpr size_t MAX_SGE_PER_WRID = 4;
    class alignas(64) wrid_slot {
        std::mutex lock;
        wrid_t slot_wrid = 0;
        size_t pop_count = 0;
        std::array<ack_key*, MAX_ACK_PER_WRID> acks = {};
        bool op_inprog = false;
        bool slot_inuse = false;
        
        void _attach(ack_key* ack) {
            size_t i = pop_count++;
            if (i < MAX_ACK_PER_WRID) {
                acks[i] = ack;
            } else {
                throw std::runtime_error("Too many acks for this wrid");
            }
            DPRINTF("polling: attach ack %p to wrid %lu [%zu]", ack, slot_wrid,
                pop_count);
        }

        public:
        void assign(wrid_t w, size_t r_idx) { 
            lock.lock();
            assert(!op_inprog && !pop_count && !slot_inuse);
            slot_wrid = w;
            op_inprog = slot_inuse = true;
            lock.unlock();
        }

        void notify_and_reset() {
            lock.lock();
            // notify
            for (size_t i = 0; i < pop_count; ++i) {
                assert(acks[i]);
                acks[i]->mark_wrid_done(slot_wrid);
            }
            memset((void*) acks.data(), 0, MAX_ACK_PER_WRID * sizeof(ack_key*));
            DPRINTF("polling: notify %zu acks for wrid %lu", pop_count, slot_wrid);
            assert(slot_inuse);

            // reset
            // do not reset slot_wrid, so it can be used to check late waiters
            // and do not reset slot_inuse, so that it can be used to distinguish done
            // slots from empty ones
            op_inprog = false;
            pop_count = 0;
            lock.unlock();
        }

        // returns true if the entry is both assigned and done, and clears slot_inuse if so,
        // marking the slot empty (so we can advance window_min)
        bool done_latch () {
            lock.lock();
            bool stat = false;
            if (!op_inprog && slot_inuse) {
                slot_inuse = false;
                stat = true;
            }
            lock.unlock();
            return stat;
        }

        // returns true if this wrid is still in flight
        bool attach_ack(wrid_t w, ack_key* ack) {
            lock.lock();
            // overrunning a future wrid is only possible if window_min was 
            // incremented since we read it (and still very unlikely then)
            // but it's possible and harmless, so we may as well allow it
            assert(w >= slot_wrid && 
                (slot_wrid % WRID_WINDOW) == (w % WRID_WINDOW));
            bool ret = false;
            if (op_inprog && slot_wrid == w) {
                _attach(ack);
                ack->insert_wrid(w);
                ret = true;
            }
            lock.unlock();

            return ret;
        }

        wrid_slot() = default;
        wrid_slot(const wrid_slot&) = delete;
        wrid_slot(wrid_slot&&) = delete;
    };
    static constexpr size_t WRID_WINDOW = 65536;
    std::array<wrid_slot, WRID_WINDOW> window;
    std::atomic<wrid_t> window_min = 0;
    std::atomic<wrid_t> window_max = 0;
    wrid_set tbd_wrids;

    size_t inc_wrap(size_t i) {
        i = i + 1;
        if (i == WRID_WINDOW) i = 0;
        return i;
    }

    size_t get_index (wrid_t w, wrid_t wmin) {
        assert(w >= wmin);
        size_t off = w - wmin;
        size_t idx = (wmin % WRID_WINDOW) + off;
        if (idx >= WRID_WINDOW) idx -= WRID_WINDOW;
        assert(idx < WRID_WINDOW);
        return idx;
    }
    
    void new_wrid (wrid_t w, size_t r_idx, wrid_t wmin) 
    {
        assert(w >= wmin && w < wmin + WRID_WINDOW); 
        size_t i = get_index(w, wmin);
        window[i].assign(w, r_idx);
    }

    void process_tbd_wrids() {
        assert(!tbd_wrids.empty());
        auto it = tbd_wrids.begin();
        wrid_t min_wrid = *it;

        wrid_t wmin = window_min.load(std::memory_order_acquire);
        assert(min_wrid >= wmin && min_wrid < wmin + WRID_WINDOW);

        for (; it != tbd_wrids.end(); ++it) {
            size_t i = get_index(*it, wmin);
            window[i].notify_and_reset();
        }
        
        if (min_wrid == wmin) { // advance window_min to the first non-done slot
            size_t i = get_index(min_wrid, wmin);
            wrid_t w = min_wrid;
            while (window[i].done_latch()) {
                DPRINTF("polling: entry %lu (wrid %lu) latched out", i, w);
                ++w;
                i = inc_wrap(i);
            }
            assert(w > wmin);
            DPRINTF("polling: new window_min %lu", w);
            window_min.store(w, std::memory_order_release);
        }
        tbd_wrids.clear();
    }

public:
    static constexpr uint64_t POISON_WRID = ULONG_MAX;

    // reserve slots in the wrid window
    wrid_set alloc_wrids(size_t count) 
    {
        assert(count && count < WRID_WINDOW);
        wrid_set wrids;
        wrid_t base = window_max.fetch_add(count);

        wrid_t wmin = window_min.load(std::memory_order_acquire);
        assert(base >= wmin);
        while (base+count-1 >= wmin + WRID_WINDOW) {
            _mm_pause();
            wmin = window_min.load(std::memory_order_acquire);
        }

        wrids.set_base(base);
        size_t i = 0;
        for (wrid_t w = base; w < base + count; ++w, ++i) {
            new_wrid(w, w - base, wmin);
            wrids.insert(w);
        }
        assert(i == count);

        return wrids;
    }

    // register this ack_key as a waiter for these wrids
    //
    // the code that creates the ack_key is responsible for ensuring that it is not destroyed
    // until all registered wrids are done (enforced by an assert in the destructor)
    void attach_wrids(ack_key* ack, const wrid_set& wrids) {    
        wrid_t wmin = window_min.load(std::memory_order_acquire);
        for (auto it = wrids.begin(); it != wrids.end(); ++it) {
            wrid_t w = *it;
            if (w < wmin) continue; // this wrid is already done
            assert(w < wmin + WRID_WINDOW);
            size_t i = get_index(w, wmin);
            window[i].attach_ack(w, ack);
        }
    }

    void add_tbd_wrid(wrid_t w) {
        if (tbd_wrids.empty()) {
            tbd_wrids.set_base(w);
        } else if ((w - tbd_wrids.get_base()) >= MAX_WR_ACK_RANGE) {
            process_tbd_wrids();
            assert(tbd_wrids.empty());
            tbd_wrids.set_base(w);
        }
        tbd_wrids.insert(w);
    }

    void complete_tbd_wrids() {
        if (!tbd_wrids.empty()) {
            process_tbd_wrids();
            assert(tbd_wrids.empty());
        }
    }

    PollingData() = default;
    PollingData(const PollingData&) = delete;
    PollingData(PollingData&&) = delete;
};

} // namespace loco
