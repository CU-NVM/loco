/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#ifndef _LOCO_UTIL_H_
#define _LOCO_UTIL_H_

#include <system_error>
#include "uset.h"

namespace loco {

#ifdef LOCO_DEBUG
#define _STRINGIZE(s) #s
#define STRINGIZE(s) _STRINGIZE(s)

#define DPRINTF(fmt, ...) do { \
    fprintf(stderr, __FILE__ ": " STRINGIZE(__LINE__) ": " \
                        fmt "\n" __VA_OPT__(,) __VA_ARGS__); \
} while (0)
#else 
#define DPRINTF(...)
#endif

inline std::system_error sys_error (int errnum, std::string what) {
        return std::system_error(errnum, std::generic_category(), what);
}

// pthreads wrapper around a ttas spinlock
class spinlock {
    pthread_spinlock_t _lock;

    public:
    bool try_lock () {
        int s = pthread_spin_trylock(&_lock);
        if (s == EBUSY) {
            return false;
        } else if (s != 0) {
            throw sys_error(s, "Failed to trylock spinlock");
        } else return true;
    }

    void lock () {
        int s = pthread_spin_lock(&_lock);
        if (s) {
            throw sys_error(s, "Failed to lock spinlock");
        }
    }

    void unlock() {
        int s = pthread_spin_unlock(&_lock);
        if (s) {
            throw sys_error(s, "Failed to unlock spinlock");
        }
    }

    spinlock () {
        int s = pthread_spin_init(&_lock, PTHREAD_PROCESS_PRIVATE);
        if (s != 0) {
            throw sys_error(s, "Failed to create spinlock");
        }
    }
};

const size_t MAX_LOCO_NODE = 511;
using node_set = ::uset<uint32_t, MAX_LOCO_NODE, false>;

static inline void __crc32(uint32_t& hash_out, volatile uint32_t* u, size_t z) {
    while (z >= 4) {
        hash_out = __builtin_ia32_crc32si(hash_out, *(u++));
        z -= 4;
    }
    uint16_t* us = (uint16_t*) u;
    if (z >= 2) {
        hash_out = __builtin_ia32_crc32hi(hash_out, *(us++));
        z -= 2;
    }
    uint8_t* uc = (uint8_t*) us;
    if (z != 0) {
        hash_out = __builtin_ia32_crc32qi(hash_out, *(uc++));
        z -= 1;
    }
}

static inline uint32_t crc32(void* data, size_t len) {
    uint32_t hash_out = 0;
    __crc32(hash_out, (uint32_t*) data, len);
    return hash_out;
}

template <class T>
uint32_t crc32(const volatile T* v) {
   uint32_t hash_out = 0;
   __crc32(hash_out, (uint32_t*) v, sizeof(T));
   return hash_out;
}

static inline bool thread_bind_cpu(uint64_t cpu) {
    cpu_set_t bind_set;
    CPU_ZERO(&bind_set);
    CPU_SET((int) cpu, &bind_set);
    int s = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t),
        &bind_set);
    return (s == 0);
}

namespace util {

// a hash, a valid bit, and a value,
// packed for network transmission
template<class V>
class alignas(64) hashval {
    V val;
    uint32_t hash;
    uint32_t vbit = 0; // 32-bit for padding
    
    void set(const volatile V& v, bool make_valid) volatile {
        val = v;
        hash = crc32(&val);
        set_valid(make_valid);
    }
        
    public:
    
    bool is_valid () const volatile {
        return (bool) vbit;
    }

    bool is_correct() const volatile {
        uint32_t c_hash = crc32(&val);
        return c_hash == hash;
    }

    void set_valid(bool make_valid) volatile {
        vbit = make_valid ? 1 : 0;
    }

    // legacy method used by squeue
    bool valid () const volatile { 
        return is_valid() && is_correct();
    }

    V value() const volatile {
        return val;
    }

    // legacy method used by squeue
    void unhash () volatile {
        ++hash;
    }

    hashval (const V* src, bool make_valid = true) {
        set(*src, make_valid);
    }

    hashval(const hashval&) = default;

    hashval(const volatile hashval& oth) {
        val = oth.val;
        hash = oth.hash;
        vbit = oth.vbit;
    }
        
    hashval& operator=(const hashval&) = default;
    
    // this operator returns void rather than a reference because
    // the reference would be volatile and gcc will warn every time it goes
    // unused
    void operator=(const volatile hashval& oth) volatile {
        val = oth.val;
        hash = oth.hash;
        vbit = oth.vbit;
    }
};

} // namespace util

} // namespace loco

#endif // _LOCO_UTIL_H_
