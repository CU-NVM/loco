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
#include "uset.h"
#include <iostream>
#include <thread>
#include <vector>
//TODO: fix this test!

// unit tests for the uset & xuset types

constexpr size_t SET_MAX = 1023;
constexpr size_t NUM_THREADS = 8; // must evenly divide SET_MAX+1

const size_t XUSET_BASE = 6584128;
// these must be sorted and all < XUSET_BASE for the test to work
const unsigned XUSET_UNDERS[] = {XUSET_BASE - SET_MAX + 1, XUSET_BASE - 1000,
    XUSET_BASE - 703, XUSET_BASE - 154, XUSET_BASE - 41, XUSET_BASE - 1};
const size_t UNDER_COUNT = 6; 

struct mt_test_param {
    pthread_barrier_t* bar;
    void* set_v;
    unsigned width;
    unsigned off;
};

/* Multithreaded test separated into phases by barriers:
 * Phase 1: Threads concurrently insert a chunk of values
 * Phase 2: Threads concurrently test the next thread's inserted values
 * Phase 3: Threads interweave deletion of half their values with testing
 *      the undeleted half of the next thread's values
 * Phase 4: Threads delete the remaining half of their values, then wait until
 *      the set is empty to exit
 */
void mt_uset_test(mt_test_param p) {
    uset<unsigned, SET_MAX, true>* set = (uset<unsigned, SET_MAX, true>*) p.set_v;
    pthread_barrier_wait(p.bar); // phase 1
    for (unsigned i = p.off; i < p.off + p.width; i += 2) {
        set->insert(i);
    }

    pthread_barrier_wait(p.bar); // phase 2
    unsigned base = (p.off + p.width) % (SET_MAX+1);
    for (unsigned i = base; i < base + p.width; ++i) {
        if (i % 2) {
            if (set->contains(i)) throw std::runtime_error("False positive!");
        } else {
            if (!set->contains(i)) throw std::runtime_error("False negative!");
        }
    }

    pthread_barrier_wait(p.bar); // phase 3
    unsigned half = p.width / 2;
    for (unsigned i = p.off, j = base + half; i < p.off + half; i += 2, j += 2) {
        if (!set->contains(i)) throw std::runtime_error("False negative!");
        set->remove(i);
        if (set->contains(i)) throw std::runtime_error("False positive!");

        if (!set->contains(j)) throw std::runtime_error("False negative!");
    }

    pthread_barrier_wait(p.bar); // phase 4
    for (unsigned i = p.off + half; i < p.off + p.width; i += 2) {
        if (!set->contains(i)) throw std::runtime_error("False negative!");
        set->remove(i);
        if (set->contains(i)) throw std::runtime_error("False positive!");
    }

    while (!set->empty()) {
        _mm_pause();
    }
}

void mt_xuset_test (mt_test_param p) {
    xuset<uint64_t, SET_MAX, true>* set = (xuset<uint64_t, SET_MAX, true>*) p.set_v;
    pthread_barrier_wait(p.bar); // phase 1
    for (uint64_t i = p.off; i < p.off + p.width - 2; i += 2) {
        set->insert(i);
    }
    set->insert((uint64_t) pthread_self());

    pthread_barrier_wait(p.bar); // phase 2
    uint64_t base = (p.off + p.width) % (SET_MAX+1);
    for (uint64_t i = base; i < base + p.width - 2; ++i) {
        if (i % 2) {
            if (set->contains(i)) throw std::runtime_error("False positive!");
        } else {
            if (!set->contains(i)) throw std::runtime_error("False negative!");
        }
    }
    if (!set->contains((uint64_t) pthread_self())) {
        throw std::runtime_error("False negative!");
    }

    pthread_barrier_wait(p.bar); // phase 3
    uint64_t half = p.width / 2;
    for (uint64_t i = p.off, j = base + half; i < p.off + half; i += 2, j += 2) {
        if (!set->contains(i)) throw std::runtime_error("False negative!");
        set->remove(i);
        if (set->contains(i)) throw std::runtime_error("False positive!");

        if (j < (base + half - 2) && 
            !set->contains(j)) throw std::runtime_error("False negative!");
    }

    pthread_barrier_wait(p.bar); // phase 4
    for (uint64_t i = p.off + half; i < p.off + p.width-2; i += 2) {
        if (!set->contains(i)) throw std::runtime_error("False negative!");
        set->remove(i);
        if (set->contains(i)) throw std::runtime_error("False positive!");
    }
    if (!set->contains((uint64_t) pthread_self())) throw std::runtime_error("False negative!");
    set->remove((uint64_t) pthread_self());

    while (!set->empty()) {
        _mm_pause();
    }
}
    

int main () {
    
    uset<unsigned, SET_MAX> test_set_1, test_set_2;

    for (unsigned i = 0; i <= SET_MAX; i += 2) {
        test_set_1.insert(i);
    }
    test_set_2 = test_set_1;

    // test insert/query/remove
    for (unsigned i = 0; i <= SET_MAX; i += 2) {
        if (i % 2) {
            if (test_set_1.contains(i)) throw std::runtime_error("False positive!");
        } else {
            if (!test_set_1.contains(i)) throw std::runtime_error("False negative!");
            test_set_1.remove(i);
            if (test_set_1.contains(i)) throw std::runtime_error("False positive!");
        }
    }
    if (!test_set_1.empty()) {
        throw std::runtime_error("Incorrect size!");
    }

    // test iteration
    unsigned i = 0;
    for (auto it = test_set_2.begin(); it != test_set_2.end(); ++it) {
        if (*it != i) {
            throw std::runtime_error("Iterator mismatch!");
        }
        i += 2;
    }

    // test iteration across variable gaps
    uset<unsigned, SET_MAX> test_set_3;
    const unsigned comp[] = {11, 29, 65, 473, 629, 939, 1023};
    const size_t comp_len = 7;
    for (i = 0; i < comp_len; ++i) {
        test_set_3.insert(comp[i]);
    }

    i = 0;
    for (auto it = test_set_3.begin(); it != test_set_3.end(); ++it, ++i) {
        if (i == comp_len) {
            throw std::runtime_error("Too many elements!");
        }
        if (*it != comp[i]) {
            throw std::runtime_error("Iterator mismatch!");
        }
    }
    if (i < comp_len) {
        throw std::runtime_error("Missing elements!");
    }
        
    // test uset union
    test_set_3 |= test_set_2;
    i = 0;
    unsigned j = 0;
    for (auto it = test_set_3.begin(); it != test_set_3.end(); ++it, i += 2) {
        unsigned v = *it;
        if (v % 2) {
            if (v != comp[j]) {
                throw std::runtime_error("Iterator mismatch!");
            }
            ++j;
            i -= 2;
        } else if (v != i) {
            throw std::runtime_error("Iterator mismatch!");
        }
    }

    test_set_2.clear();
    if (test_set_2.begin() != test_set_2.end()) {
        throw std::runtime_error("Clear failed!");
    } 

    // test multithreaded operation
    mt_test_param param;
    uset<unsigned, SET_MAX, true> mt_test_set;
    pthread_barrier_t bar;
    int s = pthread_barrier_init(&bar, NULL, NUM_THREADS);
    if (s) throw std::runtime_error("Error initializing barrier!");
    param.set_v = (void*) &mt_test_set;
    param.bar = &bar;
    assert(!((SET_MAX+1) % NUM_THREADS));
    param.width = (SET_MAX + 1) / NUM_THREADS;
    param.off = 0;
    std::vector<std::thread> test_threads;
    
    for (i = 0; i < NUM_THREADS; ++i) {
        test_threads.emplace_back(mt_uset_test, param);
        param.off += param.width;
    }
    assert(param.off == (SET_MAX+1));
    for (auto& thread : test_threads) {
        thread.join();
    }
    if (!mt_test_set.empty()) {
        throw std::runtime_error("False positives!");
    }
    test_threads.clear();

    // test xuset features
    xuset<uint64_t, SET_MAX+1, false> st_test_xuset (XUSET_BASE);

    for (i = 0; i < SET_MAX; i += 2) {
        st_test_xuset.insert(XUSET_BASE + i);
    }

    i = 0;
    for (auto it = st_test_xuset.begin(); it != st_test_xuset.end(); ++it, i += 2) {
        if (!st_test_xuset.contains(XUSET_BASE + i)) throw std::runtime_error("False negative!");
        if (*it != XUSET_BASE + i) {
            throw std::runtime_error("Iterator mismatch!");
        }
    }

    for (i = 0; i < UNDER_COUNT; ++i) {
        st_test_xuset.insert(XUSET_UNDERS[i]);
    }
    
    auto it = st_test_xuset.begin();
    for (i = 0; i < UNDER_COUNT; ++it, ++i) {
        if (!st_test_xuset.contains(XUSET_UNDERS[i])) {
            throw std::runtime_error("False negative!");
        }
        if (*it != XUSET_UNDERS[i]) {
            throw std::runtime_error("Iterator mismatch!");
        }
    }

    for (i = 0; i < SET_MAX; ++it, i += 2) {
        if (!st_test_xuset.contains(XUSET_BASE + i)) {
            throw std::runtime_error("False negative!");
        }
        if (st_test_xuset.contains(XUSET_BASE + i + 1)) {
            throw std::runtime_error("False positive!");
        }
        if (*it != XUSET_BASE + i) {
            throw std::runtime_error("Iterator mismatch!");
        }
    }
    
    for (i = 2; i < SET_MAX; i += 2) {
        if (!st_test_xuset.contains(XUSET_BASE + i)) {
            throw std::runtime_error("False negative!");
        }
        st_test_xuset.remove(XUSET_BASE + i);
        if (st_test_xuset.contains(XUSET_BASE + i)) {
            throw std::runtime_error("False positive!");
        }
    }

    i = 0;
    for (it = st_test_xuset.begin(); it != st_test_xuset.end(); ++it, ++i) {
        if (i == UNDER_COUNT) {
            if (*it != XUSET_BASE) {
                throw std::runtime_error("Missing element!");
            }
        } else {
            if (*it != XUSET_UNDERS[i]) {
                throw std::runtime_error("Missing element!");
            }
        }
    }
    if (i != UNDER_COUNT+1) {
        throw std::runtime_error("Missing elements!");
    }

    // mt xuset test
    xuset<uint64_t, SET_MAX+1, true> mt_test_xuset;
    param.off = 0;
    param.set_v = (void*) &mt_test_xuset;
    for (i = 0; i < NUM_THREADS; ++i) {
        test_threads.emplace_back(mt_uset_test, param);
        param.off += param.width;
    }
    assert(param.off == (SET_MAX+1));
    for (auto& thread : test_threads) {
        thread.join();
    }
    mt_test_xuset.clear();
    if (!mt_test_xuset.empty()) {
        throw std::runtime_error("Incorrect size!");
    }    
 
    return 0;
};
