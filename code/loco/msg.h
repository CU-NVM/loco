/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#ifndef _LOCO_MSG_H_
#define _LOCO_MSG_H_
#include <exception>
#include <string>
#include <cassert>
#include <mutex>
#include <condition_variable>
#include <unordered_map>

#include "uset.h"
#include "util.h"
//TODO: merge this with lf.h

namespace loco {

static constexpr uint64_t LOCO_MSG_CHANNEL_JOIN = 0x1;
static constexpr uint64_t LOCO_MSG_CHANNEL_CONN = 0x2;
static constexpr uint64_t LOCO_MSG_REMOTE_BYE = 0x3;

/* This number is an upper bound on node count used for resource allocation.
 * You (probably) won't hit hard errors immediately if
 * you exceed it, but you're likely to encounter various forms of resource
 * exhaustion (CQs, buffer pool, etc) if you increase much past it. 
 */
static constexpr size_t LOCO_NODE_ALLOC = 16;

class lf_events;
class lf_msgpool;
class lf_peer;
class lf_device;
static constexpr size_t MAX_MSG_LEN = 0x1000;

/* 
 * General-purpose format for fast RDMA message passing. Consists of
 * a 64-bit message type, num_words 64-bit words, and num_str arbitrary-length strings.
 * This class is intended to be used as wrapper metadata on the stack,
 * without copying the contents of the the message buffer. 
 *
 * The message is laid out in memory as so:
 * <64-bit type>
 * <32-bit word count>
 * <32-bit string count>
 * <array of 64-bit words>
 * <array of 32-bit string offsets, except for offset 0>
 * <concatenated, null-terminated arbitrary-length strings>
 */
class lf_msg {
    friend lf_msgpool;

    struct hdr {
        uint64_t type;
        uint32_t num_word;
        uint32_t num_str;
    };
    // message pool which owns the buffer
    lf_msgpool* msg_pool;
    // pointer to the header at the beginning of the message
    hdr* header;
    // word array in the message
    uint64_t* words;
    // array of string offsets in the message. there are num_str-1 offsets, 
    // since string 0 always has offset 0
    uint32_t* str_off;
    // total length of the message
    size_t msg_len = 0;
    // next string to add (for recv, always num_str + 1)
    size_t next_str = 0;

    inline char* base_string_addr() const {
        assert(words);
        // if there are 0 or one strings, there are no string offsets
        if (header->num_str <= 1) {
            return (char*) str_off;
        } else {
            return (char*) &str_off[header->num_str-1];
        }
    }

    inline size_t leading_fixed_size () const {
        return base_string_addr() - (char*) header;
    }

    inline void calc_pointers();

    // transmit constructor: allocate the fixed size tables in the provided buffer
    lf_msg(void* buf, lf_msgpool* mp) : msg_pool(mp) {
        header = (hdr*) buf;
        words = NULL;
    }

    public:
    // recv constructor: parse the wire format
    // TODO: encapsulate in msgpool, so it can be private again
    lf_msg(void* buf, uint32_t len, lf_msgpool* mp);

    void allocate(uint64_t tp, uint32_t n_word, uint32_t n_str, size_t rcount); 

    uint64_t get_type () const {
        return header->type;
    }

    uint64_t get_num_word () const {
        return header->num_word;
    }
    
    uint32_t get_num_str () const {
        return header->num_str;
    }

    size_t get_len () const {
        return msg_len;
    }

    size_t get_str_len(size_t i) const {
        if (i >= header->num_str) {
            throw std::runtime_error("String index out of range!");
        } else if (i >= next_str) {
            throw std::runtime_error("This string has not been assigned yet!");
        } else if (i == header->num_str-1) {
            size_t off = (i == 0) ? 0 : str_off[i-1];
            return msg_len - (leading_fixed_size() + off) - 1;
        } else if (i == 0) {
            return str_off[0] - 1;
        } else {
            return str_off[i] - str_off[i-1] - 1;
        }
    }

    const char* get_str(size_t i) const {
        if (i >= header->num_str) {
            throw std::runtime_error("String index out of range!");
        }
        if (i >= next_str) {
            throw std::runtime_error("This string has not been assigned yet!");
        }
        size_t off = (i == 0) ? 0 : str_off[i-1];
        return (const char*) base_string_addr() + off;
    }

    std::string_view get_sv (size_t i) const {
        return std::string_view(get_str(i), get_str_len(i));
    }

    void add_str (const char* s, size_t len) {
        if (!words) {
            throw std::runtime_error("Message has not been allocated!");
        }

        if (next_str >= header->num_str) {
            throw std::runtime_error("Adding more strings than allocated!");
        }

        size_t off = (next_str == 0) ? 0 : str_off[next_str-1];
        assert(next_str == 0 || off != 0);

        size_t end_off = off + len + 1; // null terminator
        if (end_off + leading_fixed_size() > MAX_MSG_LEN) { 
            throw std::runtime_error("Not enough space for string!");
        }
        if (next_str < header->num_str-1) {
            assert(end_off > 0);
            // the offset of string 1 is stored at index 0, and so on
            str_off[next_str] = end_off;
        } 
        ++next_str;

        char* dest = base_string_addr() + off;
        memcpy(dest, s, len);
        dest[len] = 0;
        msg_len += len + 1;
    }

    void add_str(std::string s) {
        add_str(s.data(), s.size());
    }

    void recycle (lf_peer* owner) const; 

    void set_word(size_t i, uint64_t w) {
        if (!words) {
            throw std::runtime_error("Message has not been allocated!");
        }

        if (i > header->num_word) {
            throw std::runtime_error("Word index out of range!");
        }
        words[i] = w;
    }

    uint64_t get_word (size_t i) const {
        if (i > header->num_word) {
            throw std::runtime_error("Word index out of range!");
        }
        return words[i];
    }

#ifdef LOCO_DEBUG
    void* get_base () const {
        return (void*) header;
    }
#endif

    // send the message to this peer 
    void send_to (lf_peer* remote, lf_events* events);
};

/* A class for managing a pool of message buffers.*/
class lf_msgpool {
    friend lf_msg;

    // TODO: dynamic msgpool, batched messages
    static constexpr size_t BUF_LEN = MAX_MSG_LEN;
    static constexpr size_t POOL_LEN = 0x40000000; // 1 GB hugepage 
    static constexpr size_t TOTAL_BUFS = POOL_LEN / BUF_LEN;
    // we reserve some buffers so that they are available
    // for transforming lazy buffers at send time (and for allocating new rx buffers)
    static constexpr size_t RESERVE_COUNT = TOTAL_BUFS / LOCO_NODE_ALLOC;
    static constexpr size_t RESERVE_THRESH = TOTAL_BUFS - RESERVE_COUNT;

    static constexpr int MSGBUF_ACCESS =
        (IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);

    static constexpr int MSGBUF_MAP_FLAGS =
        (MAP_PRIVATE | MAP_ANON | MAP_HUGETLB | MAP_HUGE_1GB);

    std::mutex pool_lock;
    ibv_mr* buf_mr;
    uintptr_t base;
    uset<size_t, TOTAL_BUFS> free_set;
    std::unordered_map<void*, void*> lazy_buf_map;

    std::unordered_map<void*, size_t> tx_refcnt;
    std::mutex refcnt_lock;
    std::condition_variable bufwait_cv;

    void* make_lazy_buf() {
        void* lazy_buf = malloc(BUF_LEN);
        memset(lazy_buf, 0, BUF_LEN);
        return lazy_buf;
    }

    void* _get_buf (bool force) {
        if (free_set.empty()) {
            if (force) {
                throw std::runtime_error("Exhausted message pool!");
            } else {
                return make_lazy_buf();
            }
        }

        size_t buf_idx = *(free_set.begin());
        if (!force && buf_idx >= RESERVE_THRESH) {
            return make_lazy_buf();
        }
        
        void* buf = idx_to_buf(buf_idx);
        free_set.remove(buf_idx);
        return buf;
    }

    void _put_buf (void* buf) {
        assert(!((uintptr_t) buf & (BUF_LEN-1)));
        memset(buf, 0, BUF_LEN);
        size_t buf_idx = buf_to_idx(buf);
        free_set.insert(buf_idx);
    }

    lf_msg _get_msg () {
        lf_msg m = lf_msg(_get_buf(false), this);
        assert(m.get_num_word() == 0 && m.get_num_str() == 0);
        return m;
    }

    void set_refcnt(void* buf, size_t count) {
        refcnt_lock.lock();
        auto emplit = tx_refcnt.try_emplace(buf, count);
        if (!emplit.second) {
            throw std::runtime_error("Trying to reassign reference count!");
        }
        refcnt_lock.unlock();
    }

    bool _buf_pending (void* buf) {
        auto f_it = tx_refcnt.find(buf);
        return (f_it != tx_refcnt.end());
    }

    public:

    void* idx_to_buf (size_t i) {
        if (i >= TOTAL_BUFS) {
            throw std::runtime_error("Invalid buffer index!");
        }
        return (void*) (base + (BUF_LEN * i));
    }

    size_t buf_to_idx (void* buf) {
        if (((uintptr_t) buf < base || (uintptr_t) buf >= base + POOL_LEN)
                || ((uintptr_t) buf & (BUF_LEN - 1))) {
            throw std::runtime_error("Invalid buffer pointer!");
        }
        return ((uintptr_t) buf - base) / BUF_LEN;
    }


    uint32_t lkey() const {
        return buf_mr->lkey;
    }

    void alloc_mmsg (lf_msg* mvec, size_t count) {
        pool_lock.lock();
        for (size_t i = 0; i < count; ++i) {
            mvec[i] = _get_msg();
        }
        pool_lock.unlock();
    }

    lf_msg alloc_msg () {
        pool_lock.lock();
        lf_msg m = _get_msg();
        pool_lock.unlock();
        return m;
    }
    
    void alloc_bufs (void** bufvec, size_t count) {
        assert(count > 0);
        pool_lock.lock();
        for (size_t i = 0; i < count; ++i) {
            bufvec[i] = _get_buf(true);
        }
        pool_lock.unlock();
    }

    void alloc_bufs_sge(ibv_sge* sgevec, size_t count) {
        assert(count > 0);
        pool_lock.lock();
        for (size_t i = 0; i < count; ++i) {
            sgevec[i].addr = (uint64_t) _get_buf(true);
            sgevec[i].length = BUF_LEN;
            sgevec[i].lkey = lkey();
        }
        pool_lock.unlock();
    }

    // Directly free a buffer by its index
    // Used to free peer recv buffers at endpoint shutdown
    void direct_free (size_t buf_idx) {
        pool_lock.lock();
        void* buf = idx_to_buf(buf_idx);
        _put_buf(buf);
        pool_lock.unlock();
    }

    // Free a recieved message buffer
    void rx_free (const lf_msg& msg) {
        pool_lock.lock();
        _put_buf((void*) msg.header);
        pool_lock.unlock();
    }   

    // Decrement this send buffer's reference count, freeing it if it becomes zero
    void tx_free(void* buf) {
        refcnt_lock.lock();
        auto f_it = tx_refcnt.find(buf);
        if (f_it == tx_refcnt.end()) {
            throw std::runtime_error("Could not find reference count for buffer!");
        }
        
        size_t& ref_cnt = f_it->second;
        --ref_cnt;
        if (ref_cnt > 0) {
            refcnt_lock.unlock();
            return;
        }
        tx_refcnt.erase(f_it);
        refcnt_lock.unlock();
        bufwait_cv.notify_all(); // one tx buffer became free, maybe the one they're waiting on
        
        pool_lock.lock();
        _put_buf(buf);
        pool_lock.unlock();
    }

    /* If we didn't have a registered buffer available when this 
       message was allocated, hopefully we do now. */
    const void* xfrm_lazy_buf (const void* lbuf, size_t len) {
        uintptr_t buf_u = (uintptr_t) lbuf;
        assert(len <= BUF_LEN);
        if (buf_u >= base && buf_u < base + POOL_LEN) {
            return lbuf; // this is not a lazy buf
        }
        void* vlbuf = (void*) lbuf;

        void* rbuf = NULL;
        bool first_use = false;
        pool_lock.lock();
        auto f_it = lazy_buf_map.find(vlbuf);
        if (f_it == lazy_buf_map.end()) { 
            rbuf = _get_buf(true);
            [[maybe_unused]] auto emplit = lazy_buf_map.emplace(vlbuf, rbuf);
            assert(emplit.second);
            first_use = true;
        } else {
            rbuf = f_it->second;
        }
        pool_lock.unlock();

        // swing the refcount to the real buffer address
        // this is called at each posted-to endpoint, so we do it incrementally
        bool last_use = false;
        refcnt_lock.lock();
        auto ff_it = tx_refcnt.find(vlbuf); 
        assert(ff_it != tx_refcnt.end() && "Missing refcnt for lazy tx buf");
        auto emplit = tx_refcnt.try_emplace(rbuf, 0);
        ++emplit.first->second;
        --ff_it->second;
        if (ff_it->second == 0) {
            tx_refcnt.erase(ff_it);
            last_use = true;
        }
        refcnt_lock.unlock();

        if (first_use) {
            memcpy(rbuf, lbuf, len);
        }

        if (last_use) {
            pool_lock.lock();
            f_it = lazy_buf_map.find(vlbuf);
            assert(f_it != lazy_buf_map.end());
            lazy_buf_map.erase(f_it);
            pool_lock.unlock();

            // do not free until the last use to ensure that
            // malloc does not reuse this area for a new lazy buf
            // TODO: this cast could cause problems
            free(vlbuf);
        }
        return rbuf;
    }

    void wait_for_buf (void* buf) {
        std::unique_lock ulock (refcnt_lock);
        while (_buf_pending(buf)) {
            bufwait_cv.wait(ulock);
        }
        ulock.unlock();
    }

    void wait_for_msg (const lf_msg& msg) {
        wait_for_buf((void*) msg.header);
    }

    lf_msgpool (lf_device& dev);
    lf_msgpool (lf_msgpool&) = delete;
    lf_msgpool (lf_msgpool&&) = delete;

    ~lf_msgpool() noexcept(false) {
        ssize_t s = ibv_dereg_mr(buf_mr);
        if (s != 0) {
            throw sys_error(s, "Failed to unbind message MR");
        }
        s = munmap((void*) base, POOL_LEN);
        if (s != 0) {
            throw sys_error(s, "Failed to unmap message buffer");
        }
    }
        
};

} // namespace loco

#endif // _LOCO_MSG_H_
