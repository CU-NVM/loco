/*

Copyright (c) 2025, Regents of the University of Colorado

3-Clause BSD License

Redistribution and use in source and binary forms, with or without 
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this 
list of conditions and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice, 
this list of conditions and the following disclaimer in the documentation 
and/or other materials provided with the distribution.

3. Neither the name of the copyright holder nor the names of its contributors 
may be used to endorse or promote products derived from this software without 
specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND 
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED 
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE 
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE 
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL 
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR 
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER 
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, 
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE 
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
*/

#pragma once
#include <limits>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <atomic>
#include <array>
#include <functional>
#include <type_traits>
#include <stdexcept>
#include <cassert>
#include <string.h>

#include <immintrin.h>
template <class U, U len, bool MT, bool BaseMT=MT> class xuset;

/* 
 * A fast set type for unsigned integers - uses a contiguous array of 'max' bits,
 * where bit n is 1 if the set contains value n. Constant-time insertion/deletion/query,
 * log-time-ish iteration. This design can be space-expensive for large 'max' values,
 * (NUM_SLOTS*8 bytes) although it may still beat std::set if the keyspace is densely utilized.
 *
 * Supports *either* iteration or lock-free operation, depending on lock_free
 * template param. Not thread-safe if lock_free == false.
 */
template <class U, U max, bool lock_free = false>
class uset {
protected:
    static_assert(!std::numeric_limits<U>::is_signed, "uset holds unsigned values only");
    friend xuset<U, max, lock_free>;

    using slot_int_t = uint64_t;

    static constexpr slot_int_t SLOT_WIDTH = sizeof(slot_int_t);
    static constexpr slot_int_t SLOT_BITS = SLOT_WIDTH * CHAR_BIT; 

    class nonatomic_slot {
        slot_int_t slot = 0;
    
    public: 
        inline slot_int_t test_bit(slot_int_t bit) const {
            return slot & bit;
        }

        inline void set_bits(slot_int_t bit) {
            slot |= bit;
        }

        inline void set_bits(const nonatomic_slot& s) {
            slot |= s.slot;
        }

        inline void clear_bits(slot_int_t bit) {
            slot &= ~bit;
        }

        inline bool empty () const {
            return slot == 0;
        }

        inline void clear() {
            slot = 0;
        }

        // returns the index of the lowest set bit >= min_bit
        // if no such bit exists, returns SLOT_BITS
        static inline slot_int_t get_next_bit (slot_int_t slot, slot_int_t min_bit) {
            assert(min_bit <= SLOT_BITS);
            if (min_bit == SLOT_BITS) {
                return SLOT_BITS;
            } else {
                slot_int_t mask = -1ul << min_bit;
                return __builtin_ia32_tzcnt_u64(slot & mask);
            }
        }

        // returns the index of the highest set bit < max_bit
        // if no such bit exists, returns SLOT_BITS
        static inline slot_int_t get_prev_bit (slot_int_t slot, slot_int_t max_bit) {
            assert(max_bit <= SLOT_BITS);
            slot_int_t mask = -1ul >> (SLOT_BITS - max_bit);
            slot_int_t nbit = SLOT_BITS - __builtin_ia32_lzcnt_u64(slot & mask);
            if (nbit == 0) { // no bits in masked slot
                return SLOT_BITS;
            } else {
                return nbit - 1;
            }
        }

        inline slot_int_t next_bit(slot_int_t min_bit) const {
            return get_next_bit(slot, min_bit);
        }

        inline slot_int_t prev_bit(slot_int_t max_bit) const {
            return get_prev_bit(slot, max_bit);
        }
    };

    class atomic_slot {
        static_assert(std::atomic<slot_int_t>::is_always_lock_free,
                "slot_int_t does not support atomic ops");
        std::atomic<slot_int_t> slot = 0;

    public:
        inline slot_int_t test_bit(slot_int_t bit) const {
            return slot.load() & bit;
        }

        inline void set_bits(slot_int_t bit) {
            slot.fetch_or(bit);
        }

        inline void set_bits(const atomic_slot& s) {
            slot |= s.slot.load();
        }

        inline void clear_bits(slot_int_t bit) {
            slot.fetch_and(~bit);
        }

        inline bool empty () const {
            return slot.load() == 0;
        }

        inline void clear() {
            slot.store(0, std::memory_order_relaxed);
        }

        inline slot_int_t next_bit(slot_int_t min_bit) const {
            return nonatomic_slot::get_next_bit(slot.load(), min_bit);
        }

        inline slot_int_t prev_bit(slot_int_t max_bit) const {
            return nonatomic_slot::get_prev_bit(slot.load(), max_bit);
        }
    };

    using slot_t = typename std::conditional<lock_free, atomic_slot, nonatomic_slot>::type;

    // range / bits per slot, rounding up
    static constexpr slot_int_t NUM_SLOTS = 
        (max / SLOT_BITS + ((max % SLOT_BITS) ? 1 : 0));
    std::array<slot_t, NUM_SLOTS> slots;    

    inline static void lookup (U key, slot_int_t& slot, slot_int_t& bit) {
        // TODO: kludge to maybe fix broken 'max' semantics
        if (key >= max) {
            throw std::runtime_error("uset key out of range!");
        }
        slot = key / SLOT_BITS;
        bit = 1ul << (key % SLOT_BITS);
    }

public: 
    uset () {
        // std::array does not construct its contents
        memset((void*) slots.data(), 0, NUM_SLOTS*sizeof(slot_t));
    }

    void insert (U key) {
        slot_int_t slot, bit;
        lookup(key, slot, bit);
        slots[slot].set_bits(bit);
    }
    uset& operator+= (U key) {
        insert(key);
        return *this;
    }

    void remove (U key) {
        slot_int_t slot, bit;
        lookup(key, slot, bit);
        slots[slot].clear_bits(bit);
    }
        
    bool contains (U key) const {
        slot_int_t slot, bit;
        lookup(key, slot, bit);
        return (bool) slots[slot].test_bit(bit);
    }

    /* --- METHODS BELOW THIS LINE ARE NOT ATOMIC, EVEN IF lock_free == true -- */
    void unite(const uset& u) {
        for (size_t i = 0; i < NUM_SLOTS; ++i) {
            slots[i].set_bits(u.slots[i]);
        }
    }
    uset& operator|= (const uset& u) {
        unite(u);
        return *this;
    }

    bool operator== (const uset& oth) const {
        for (size_t i = 0; i < NUM_SLOTS; ++i) {
            if (slots[i].test_bit(-1ul) != oth.slots[i].test_bit(-1ul)) return false;
        }
        return true;
    }

    bool operator!= (const uset& oth) const {
        return !(*this == oth);
    }

    inline void clear () {
        for (auto& slot : slots) {
            slot.clear();
        }
    }

    bool empty () const {
        // iterating backwards is faster for completions (main user of this method)
        for (auto it = slots.rbegin(); it != slots.rend(); ++it) {
            if (!it->empty()) return false;
        }
        return true;
    }

    void set_all() {
        for (auto it = slots.begin(); it != slots.end(); ++it) {
            it->set_bits(-1ul);
        }
        slot_int_t mod = max & (SLOT_BITS-1);
        if (mod != 0) { // remove bits past the max
            // TODO: 'max' should probably not be inclusive, it's counter intuitive
            slot_int_t mask = (-1ul >> (mod+1));
            slots[NUM_SLOTS-1].clear_bits(mask);
        }
    } 

    size_t hash() const {
        size_t h = 0;
        for (size_t i = 0; i < NUM_SLOTS; ++i) {
            // test_bit(-1) retrieves the slot value
            h ^= std::hash<slot_int_t>{}(slots[i].test_bit(-1ul));
        }
        return h;
    }

    // Iterators are only enabled if lock_free == false
    class iterator_impl {
        using uset_t = uset<U, max, lock_free>;
        friend uset_t;

        static constexpr slot_int_t BEGIN_SENTINEL = std::numeric_limits<slot_int_t>::max();
        static constexpr slot_int_t END_SENTINEL = max + 1;
        static constexpr slot_int_t MSB = 1ul << (uset_t::SLOT_WIDTH-1);
        static constexpr slot_int_t LSB = 1ul;
        
        static_assert(max < BEGIN_SENTINEL-2, "This type only holds integers up to 2^64 - 2");

        std::reference_wrapper<const uset_t> set_ref;
        slot_int_t current;

     protected:
        iterator_impl(const uset_t& s, bool begin) : set_ref(s) {
            if (begin) {
                current = BEGIN_SENTINEL;
            } else {
                current = END_SENTINEL;
            }
        }

     public:
        iterator_impl(const iterator_impl& oth) = default;
            
        inline iterator_impl& operator++ () {
            const uset_t& set = set_ref;
            slot_int_t slot, nbit;

            if (is_after_end()) {
                throw std::runtime_error("Trying to increment after-end iterator!");
            } else if (is_before_begin()) {
                slot = 0;
                nbit = set.slots[0].next_bit(0);
            } else {
                slot_int_t bit;
                set.lookup(current, slot, bit);
                assert(set.slots[slot].test_bit(bit));
                nbit = set.slots[slot].next_bit((current % SLOT_BITS) + 1);
            }
            
            while (nbit == SLOT_BITS && slot < NUM_SLOTS-1) {
                ++slot;
                nbit = set.slots[slot].next_bit(0);
            }

            if (nbit == SLOT_BITS) {
                current = END_SENTINEL;
            } else {
                current = nbit + slot * SLOT_BITS;
            }

            if (current > max) {
                assert(is_after_end());
                assert(slot == NUM_SLOTS-1);
            }
                
            return *this;
        }

        inline iterator_impl& operator++ (int fake) {
            return ++(*this);
        }

        inline iterator_impl& operator-- () {
            const uset_t& set = set_ref;
            slot_int_t slot, nbit;

            if (is_before_begin()) {
                throw std::runtime_error("Trying to decrement before-begin iterator!");
            } else if (is_after_end()) {
                slot = NUM_SLOTS-1;
                nbit = set.slots[slot].prev_bit(SLOT_BITS);
            } else {
                slot_int_t bit;
                set.lookup(current, slot, bit);
                assert(set.slots[slot].test_bit(bit));
                nbit = set.slots[slot].prev_bit(current % SLOT_BITS);
            }

            while (nbit == SLOT_BITS && slot > 0) {
                --slot;
                nbit = set.slots[slot].prev_bit(SLOT_BITS);
            }

            if (nbit == SLOT_BITS) {
                current = BEGIN_SENTINEL;
            } else {
                current = nbit + slot * SLOT_BITS;
            }

            if (current > max) {
                assert(is_before_begin());
                assert(slot == 0);
            }
            return *this;
        }
        
        inline iterator_impl& operator-- (int fake) {
            return --(*this);
        }

        inline U operator* () const {
            if (is_sentinel()) {
                throw std::runtime_error("Trying to dereference sentinel iterator!");
            }
            return (U) current;
        }

        inline bool operator== (const iterator_impl& oth) const {
            return current == oth.current;
        }

        inline bool operator!= (const iterator_impl& oth) const {
            return !(*this == oth);
        }

        inline bool is_after_end () const {
            return current == END_SENTINEL;
        }

        inline bool is_before_begin () const {
            return current == BEGIN_SENTINEL;
        }

        inline bool is_sentinel () const {
            return is_after_end() || is_before_begin();
        }
    };
    friend iterator_impl;

    iterator_impl begin() const {
        iterator_impl ret (*this, true);
        ++ret;
        return ret;
    }

    iterator_impl end() const {
        return iterator_impl(*this, false);
    }

    U front() const {
        return *begin();
    }

    U back() const {
        return *(end--);
    }

    size_t count () const {
        auto it = begin();
        size_t z = 0;
        while (it != end()) {
            ++z;
            ++it;
        }
        return z;
    }

};

/* 
 * An extension of the uset with a base offset which
 * maps a zero-based uset to a specific range of integers
 *
 *  The interface should be a superset of uset.
 */
template <class U, U RANGE, bool MT, bool BaseMT>
class xuset {
protected:
    using uset_t = uset<U, RANGE * 2, MT>;
    uset_t set;
    using base_t = typename std::conditional<BaseMT, std::atomic<U>, U>::type;
    base_t base = 0ul;

    static U load(const U& val) { return val; }
    static U load(const std::atomic<U>& val) 
        { return val.load(std::memory_order_acquire);}
    
    static void store(U& dest, U src) { dest = src; }
    static void store(std::atomic<U>& dest, U src) 
        { dest.store(src, std::memory_order_release); }

    // return true if >= base, false if <, throw if out of range
    inline bool check(U real_v) const {
        U lb = (base > RANGE) ? (base - RANGE) : 0;
        U ub = (base < std::numeric_limits<U>::max() - RANGE) ? (base + RANGE) :
            std::numeric_limits<U>::max();

        if (real_v < lb) throw std::runtime_error("xuset value too small!");
        else if (real_v > ub) throw std::runtime_error("xuset value too large!");
        else {
            return real_v >= base;
        }
    }
    
    // return the adjusted value to insert in the internal uset
    U map (U real_v) const {
        if (check(real_v)) {
            return (real_v - base) + RANGE;
        } else {
            return RANGE - (base - real_v);
        }
    }
            
    public:

    xuset() = default;
    xuset(const xuset& oth) : set(oth.set), base(load(oth.base)) {}

    xuset(U v) : base(v) {
        insert(v);
    }

    void insert (U v) {
        set.insert(map(v));
    }

    void remove (U v) {
        set.remove(map(v));
    }

    bool contains (U v) const {
        return set.contains(map(v));
    }

    bool empty () const {
        return set.empty();
    }

    void clear () {
        set.clear();
        store(base, 0);
    }

    void set_base (U new_base) {
        if (!empty() || base != 0) {
            throw std::runtime_error("Can only change xuset base once, when it is empty");
        }
        base = new_base;
    }

    U get_base () const {
        return load(base);
    }

    U get_max () const {
        return get_base() + RANGE;
    }

    template <class XU>
    void unite (const XU& oth) {
        if (empty() && base == 0) {
            base = (U) oth.base;
        }
        if (oth.base == base) {
            set |= oth.set;
        } else {
            for (auto it = oth.begin(); it != oth.end(); ++it) {
                insert(*it);
            }
        }
    }

    template <class XU>
    void operator|= (const XU& oth) {
        unite(oth);
    }

    operator bool () const {
        return !empty();
    }

    void operator= (const xuset& oth) {
        set = oth.set;
        base = load(oth.base);
    }

    class iterator_impl {
    protected:
        friend xuset;
        U base;
        typename uset_t::iterator_impl set_it;

        iterator_impl() = default;

        iterator_impl (const xuset& x, bool begin) : base(x.base),
                set_it( (begin) ? x.set.begin() : x.set.end() ) 
        {}

    public:
        iterator_impl(const iterator_impl& oth) = default;

        bool is_after_end() {
            return set_it.is_after_end();
        }

        bool is_before_begin() {
            return set_it.is_before_begin();
        }

        U operator*() {
            U map_v = *set_it;
            // perform the reverse of map()
            // but we don't have to check that the values are in range
            if (map_v < RANGE) {
                return map_v + (base - RANGE);
            } else {
                return map_v - RANGE + base;
            }
        }
        
        iterator_impl& operator++ () {
            ++set_it;
            return *this;
        }

        iterator_impl& operator++ (int fake) {
            return ++(*this);
        }

        iterator_impl& operator-- () {
            --set_it;
            return *this;
        }

        iterator_impl& operator-- (int fake) {
            return --(*this);
        }

        bool operator== (const iterator_impl& oth) const {
            return set_it == oth.set_it;
        }

        bool operator!= (const iterator_impl& oth) const {
            return !(*this == oth);
        }
    };
    
    friend iterator_impl;

    iterator_impl begin() const { return iterator_impl(*this, true); }

    iterator_impl end() const { return iterator_impl(*this, false); }
};

template<class U, U range, bool MT>
struct std::hash < uset<U, range, MT> > {
    size_t operator() (uset<U, range, MT> x) const {
        return x.hash();
    }
};
        

