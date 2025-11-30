/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#ifndef _LOCO_KVSTORE_H_
#define _LOCO_KVSTORE_H_
#include <shared_mutex>
#include <unordered_set>

#include "loco.h"
//#include "array_lock.h"
#include "cas_array_lock.h"

namespace loco {

// a kvstore entry. contains a 64-bit key,
// a 32-bit hash and valid bit, and
// an arbitrary-size value
template<class V>
class alignas(64) kv_entry {
    uint64_t key;
    uint32_t hash;
    uint32_t vbit = 0;
    V val;
    
    void set(uint64_t k, const volatile V& v, bool make_valid) volatile {
        key = k;
        val = v;
        hash = crc32(&val);
        set_valid(make_valid);
    }
        
    public:
    
    bool key_match (uint64_t k) const volatile {
        return key == k;
    }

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

    void clear() volatile {
        ++key;
        set_valid(false);
        ++hash;
    }

    V value() const volatile {
        return val;
    }

    kv_entry (uint64_t k, const V* src, bool make_valid = true) {
        set(k, *src, make_valid);
    }

    kv_entry(const kv_entry&) = default;

    kv_entry(const volatile kv_entry& oth) {
        val = oth.val;
        key = oth.key;
        hash = oth.hash;
        vbit = oth.vbit; 
    }
        
    kv_entry& operator=(const kv_entry&) = default;
    
    // this operator returns void rather than a reference because
    // the reference would be volatile and gcc will warn every time it goes
    // unused
    void operator=(const volatile kv_entry& oth) volatile {
        val = oth.val;
        key = oth.key;
        hash = oth.hash;
        vbit = oth.vbit;
    }
};
// maps 64-bit integers to a templated value type
template <class V>
class kvstore : public channel {
public:
    static constexpr size_t MAX_ASYNC_PER_THREAD = 3;
private:

    using kvent = kv_entry<V>;
    std::mutex mr_lock; // the mr objects are not actually directly accessed that frequently
    memory_region* store_mr; // stored map data
    kvent* local_store;
    size_t thread_count = 0;
    size_t max_threads;

    struct remote_locator {
        uint32_t host;
        uint32_t idx;

        bool operator== (const remote_locator& oth) const {
            return (host == oth.host && idx == oth.idx);
        }
    };

    class remote_info {
        memory_region* store;
        size_t count;
        size_t store_len;
        spinlock lock;

    public:
        remote_info (memory_region* mr) : store(mr), count(0),
            store_len(mr->get_size() / sizeof(kvent)) {}

        void dec_keycount () {
            lock.lock();
            --count;
            lock.unlock();
        }

        void inc_keycount () {
            lock.lock();
            ++count;
            lock.unlock();
        }

        wrid_set post_op(rdma_op& the_op, remote_locator rl,
                manager& cm, bool fence) 
        {
            assert(rl.idx < store_len);
            size_t off = rl.idx * sizeof(kvent);
            the_op.add_remote(store, off);
            return cm.post_rdma(the_op, fence);
        }
    };

    std::unordered_map<uint32_t, remote_info*> remotes;
    std::shared_mutex ri_lock;
    size_t num_peers;

    static constexpr size_t NUM_TRACKER_SLOTS = 32;
    // this should only be accessed by the tracker thread during execution
    ringbuffer_exchange trackers;

    ringbuffer* my_rb;

    /* Index operations */
    //std::map<uint64_t, remote_locator> index;
    std::unordered_map<uint64_t, remote_locator> index;
    std::shared_mutex idx_lock;

    std::optional<remote_locator> locate_key (uint64_t key) {
        std::optional<remote_locator> ret = std::nullopt;
        idx_lock.lock_shared();
        auto f_it = index.find(key);
        if (f_it != index.end()) {
            ret.emplace(f_it->second);
        }
        idx_lock.unlock_shared();
        return ret;
    }

    template<class UseFuncType>
    std::optional<remote_locator> get_and_use_key (uint64_t key,
        UseFuncType use_func,
        bool wait_acks)
    {
        std::optional<remote_locator> rl = std::nullopt;
        idx_lock.lock_shared();
        wrid_set wrids;
        auto f_it = index.find(key);
        if (f_it != index.end()) {
            rl.emplace(f_it->second);
        }

        use_func(key, rl, wrids);
        idx_lock.unlock_shared();

        if (wait_acks && !wrids.empty()) {
            ack_key ack (mgr());
            ack += wrids;
            ack.wait();
        }

        return rl;
    }

    bool set_key (uint64_t key, remote_locator loc) {
        idx_lock.lock();
        auto emplit = index.insert_or_assign(key, loc);
        idx_lock.unlock();
        return emplit.second;
    }

    void remove_key (uint64_t key) {
        idx_lock.lock();
        auto f_it = index.find(key);
        if (f_it == index.end()) {
            throw std::runtime_error("Deleted key not in index!");
        }
        index.erase(key);
        idx_lock.unlock();
    }

    /* Completions to asynchronously initiated operations */
    enum map_op_t { MAP_OP_NULL, MAP_OP_INSERT, MAP_OP_UPDATE, MAP_OP_READ,
                    MAP_OP_DELETE, MAP_OP_DELSTART, MAP_OP_DELDONE, MAP_OP_REBAL};

    struct tracker_ent {
        map_op_t type;
        uint64_t key;
        remote_locator loc;
    };

public:
    class kv_comp {
        std::variant<ack_key*, uint64_t, cas_array_lock::lock_req> await;
        tracker_ent trk;
        mem_ref<kvent> buf;
        bool done = true;
        bool success = false;

    protected:
        friend kvstore;
        /* These methods are called by the kvstore to fill out the op contents. */
        void await_ack(ack_key* a, uint64_t key, map_op_t op,
                    remote_locator rl, mem_ref<kvent>&& b) 
        {
            assert(op == MAP_OP_READ || op == MAP_OP_UPDATE 
                || op == MAP_OP_DELSTART);
            if (!done) {
                throw std::runtime_error("Trying to fill non-empty comp");
            }
            done = success = false;
            await.emplace<0>(a);
            trk = (tracker_ent) {.type=op, .key=key, .loc=rl};
            buf = std::move(b);
        }

        void await_tracker(uint64_t wait_slot, uint64_t key, map_op_t op,
                    remote_locator rl) 
        {
            assert(op == MAP_OP_DELETE || op == MAP_OP_INSERT);
            if (!done) {
                throw std::runtime_error("Trying to fill non-empty comp");
            }
            done = success = false;
            await.emplace<1>(wait_slot);
            trk = (tracker_ent) {.type=op, .key=key, .loc=rl};
            buf.destroy();
            DPRINTF("kv_comps: comp %p awaits tracker slot %lu", this, wait_slot);
        }

        void await_lock_acq(uint64_t key, cas_array_lock::lock_req req,
                map_op_t op, mem_ref<kvent>&& b) 
        {
            assert(op == MAP_OP_UPDATE || op == MAP_OP_INSERT);
            if (!done) {
                throw std::runtime_error("Trying to fill non-empty comp");
            }
            done = success = false;
            await.emplace<2>(req);
            trk.type = op;
            trk.key = key;
            // loc remains unset, since it is not yet known
            buf = std::move(b);
        }

        // variant which does not take a mem_ref (used for deletion)
        void await_lock_acq(uint64_t key, cas_array_lock::lock_req req,
                map_op_t op) 
        {
            assert(op == MAP_OP_DELETE);
            if (!done) {
                throw std::runtime_error("Trying to fill non-empty comp");
            }
            done = success = false;
            await.emplace<2>(req);
            trk.type = op;
            trk.key = key;
            // loc & buf not set
        }

        void mark_succeeded() {
            DPRINTF("kv_comps: comp %p succeeded", this);
            done = success = true;
        }

        void mark_failed() {
            DPRINTF("kv_comps: comp %p failed", this);
            done = true;
            success = false;
        }

        public:
        kv_comp() = default;
        kv_comp(kv_comp&) = delete;
        kv_comp(kv_comp&&) = default;

        void clear(bool expect_done, bool free_mem = true) {
            if (done != expect_done) {
                throw std::runtime_error("Trying to clear non-empty comp");
            } 
            done = true;
            success = false;
            if (free_mem) buf.destroy();
        }

        bool is_done () const {
            return done;
        }

        bool is_success () const {
            return success;
        }
    };

private:
    bool comp_op_ready (kv_comp& c) {
        assert(!c.done);
        switch(c.await.index()) {
        case 0: {
            // awaiting RDMA operations
            ack_key* ack = std::get<0>(c.await);
            bool stat = ack->is_done();
            // TODO: reuse ack_key?
            if (stat) delete ack;
            return stat;
        }
        case 1: // awaiting tracker broadcast
            return my_rb->slot_freed(std::get<1>(c.await));
        case 2: // awaiting key lock
            return lock_mgr.lock_complete(std::get<2>(c.await));
        default:
            throw std::runtime_error("Unknown variant index!");
        }
    }
            
    bool do_comp_op (kv_comp& c) {
        assert(!c.done);
        switch(c.trk.type) {
        case MAP_OP_READ: {
            volatile kvent& entry = c.buf.get();
            if (!entry.key_match(c.trk.key)) {
                c.mark_failed();
                DPRINTF("kv_comps: read of key %lu failed; entry was deleted\n",
                    c.trk.key);
            } else if (!entry.is_valid() || !entry.is_correct()) {
                DPRINTF("kv_comps: read of key %lu inconsistent, retrying\n",
                    c.trk.key);
                wrid_set lwrids;
                rdma_op read_retry_op;
                read_retry_op.add_local(&c.buf);
                auto use_func = [&](
                    uint64_t key, std::optional<remote_locator> rl, wrid_set& wrids)
                {
                    if (rl) {
                        wrids |= start_op(read_retry_op, IBV_WR_RDMA_READ, *rl);
                        lwrids = wrids;
                    }
                };

                auto rl = get_and_use_key(c.trk.key, use_func, false);
                if (rl) { 
                    ack_key* ack = new ack_key(mgr());
                    (*ack) += lwrids;
                    c.clear(false, false);
                    // note: this ends up assigning c.buf to itself (a no-op)
                    c.await_ack(ack, c.trk.key, MAP_OP_READ, *rl, std::move(c.buf));
                } else {
                    c.mark_failed();
                    DPRINTF("kv_comps: read of key %lu failed; no longer indexed",
                            c.trk.key);
                }
            } else {
                c.mark_succeeded();
                DPRINTF("kv_comps: completed read of key %lu", c.trk.key);
            }
            break;
        }
        case MAP_OP_INSERT: {
            DPRINTF("kv_comps: completed insert of key %lu", c.trk.key);
            c.mark_succeeded();
            assert(c.trk.loc.host == my_id);
            local_store[c.trk.loc.idx].set_valid(true);
            unlock_key(c.trk.key);
            break;
        }
        case MAP_OP_UPDATE: {
            DPRINTF("kv_comps: completed update on key %lu", c.trk.key);
            c.mark_succeeded();
            unlock_key(c.trk.key);
            break;
        }
        case MAP_OP_DELSTART: {
            // we have marked the remote entry invalid,
            // now tell everyone to remove it from their indices
            DPRINTF("kv_comps: broadcasting remote deletion of key %lu on host %u",
                c.trk.key, c.trk.loc.host);
            c.clear(false);
            c.trk.type = MAP_OP_DELETE;
            uint64_t slot = _push_tracker(c.trk);
            c.await_tracker(slot, c.trk.key, MAP_OP_DELETE, c.trk.loc);
            remove_key(c.trk.key);
            break;
        }
        case MAP_OP_DELETE: { // a deletion broadcast
            DPRINTF("kv_comps: completed removal of key %lu from remote indices", 
                c.trk.key);
            c.mark_succeeded();
            unlock_key(c.trk.key);
            if (c.trk.loc.host == my_id) {
                slot_reset(c.trk.loc.idx);
            } else {
                // tell the remote to free the slot.
                // does not need to be protected by a lock,
                // and does not need to be awaited
                DPRINTF("kv_comps: telling host %u to free deleted slot %u",
                    c.trk.loc.host, c.trk.loc.idx);
                tracker_ent ltrk = c.trk;
                ltrk.type = MAP_OP_DELDONE;
                _push_tracker(ltrk);
            }
            break;
        }
        default:
            throw std::runtime_error("unhandled op type for do_comp_op");
        }
        return c.done;
    }

    bool do_local_insert (kv_comp& c, std::optional<remote_locator> rl) {
        if (rl) { // key already present
            unlock_key(c.trk.key);
            c.mark_failed();
            return true;
        }

        // perform the local insertion
        // TODO: this is an awkward way to pass around the value
        kvent v (c.trk.key, (V*) c.buf.ptr(), false);

        size_t idx = get_slot();
        local_store[idx] = v;

        // inform everyone else of the insertion
        DPRINTF("kvstore: Inserting key %lu at local index %zu", 
            c.trk.key, idx);
        tracker_ent trk = {
            .type = MAP_OP_INSERT,
            .key = c.trk.key,
            .loc = {
                .host = my_id,
                .idx = (uint32_t) idx
            }
        };

        bool ins = set_key(trk.key, trk.loc);
        assert(ins);

        uint64_t wait_slot = _push_tracker(trk);
        DPRINTF("kv_comps: Insert of key %lu awaits tracker slot %lu", 
                    trk.key, wait_slot);
        c.clear(false);
        c.await_tracker(wait_slot, trk.key, MAP_OP_INSERT, trk.loc);
        return false;
    }

    bool do_local_delete(kv_comp& c, std::optional<remote_locator>& rl) 
    {
        assert(rl && rl->host == my_id);
        tracker_ent trk = {
            .type = MAP_OP_DELETE,
            .key = c.trk.key,
            .loc = *rl
        };
        size_t idx = trk.loc.idx;
        local_store[idx].clear();
        DPRINTF("kvstore: Deleting key %lu at local index %lu", trk.key, idx);

        uint64_t wait_slot = _push_tracker(trk);
        remove_key(c.trk.key);
        c.clear(false);
        DPRINTF("kv_comps: Async local del of key %lu awaits slot %lu",
                    c.trk.key, wait_slot);
        c.await_tracker(wait_slot, c.trk.key, MAP_OP_DELETE, *rl);
        return false;
    }

    bool do_remote_delete (kv_comp& c, std::optional<remote_locator>& rl) {
        assert(rl && rl->host != my_id);
        DPRINTF("kvstore: Deleting key %lu at remote %u index %u",
            c.trk.key, rl->host, rl->idx);

        // clear the entry in the remote memory
        mem_ref<kvent> src (mgr());
        uint64_t v = 0;
        // roughly equivalent to the kvent::clear() method
        src.set(kvent(c.trk.key+1, &v, false)); 

        wrid_set wrids = start_write(src, *rl);
        assert(!wrids.empty());
        ack_key* ack = new ack_key(mgr());
        (*ack) += wrids;
            
        uint64_t key = c.trk.key;
        c.clear(false);
        c.await_ack(ack, key, MAP_OP_DELSTART, *rl, std::move(src));
        return false;
    }

    bool do_update(kv_comp& c, std::optional<remote_locator>& rl) {
        uint64_t key = c.trk.key;
        if (!rl) {
            c.mark_failed();
            unlock_key(key);
            return true;
        }

        mem_ref<kvent> src = std::move(c.buf);
        wrid_set wrids = start_write(src, *rl);
        if (wrids.empty()) { // local value, operation already complete
            unlock_key(key);
            c.mark_succeeded();
            return true;
        } else { 
            ack_key* ack = new ack_key(mgr());
            (*ack) += wrids;
            DPRINTF("kv_comps: Async update of key %lu awaits ack %p", key, ack);
            c.clear(false);
            c.await_ack(ack, key, MAP_OP_UPDATE, *rl, std::move(src));
            return false;
        }
    }
        
    bool do_lock_acq_comp_op(kv_comp& c) {
        assert(!c.done);
        uint64_t key = c.trk.key;

        std::optional<remote_locator> rl = locate_key(key);

        switch (c.trk.type) {
        case MAP_OP_UPDATE:
            return do_update(c, rl);
        case MAP_OP_DELETE:
            if (!rl) { // nothing to delete
                unlock_key(key);
                c.mark_failed();
                return true;
            } else if (rl->host == my_id) {
                return do_local_delete(c, rl);
            } else {
                return do_remote_delete(c, rl);
            }
        case MAP_OP_INSERT:
            return do_local_insert(c, rl);
        default:
            throw std::runtime_error("Unhandled op type in do_lock_acq_comp_op");
        }        
    }    

    /* Tracker thread */
    std::atomic<bool> thr_exit = false;
    std::thread trk_thread;
    static constexpr unsigned TRACKER_RB_SYNC_FREQ = 1024;
    unsigned rb_sync_ctr = 0;

    void rr_tracker_consume () {
        for (auto it = trackers.cbegin(); it != trackers.cend(); ++it) {
            if (it->first == my_id) continue;
            consume_tracker(it->first, it->second);
        }

        if (++rb_sync_ctr == TRACKER_RB_SYNC_FREQ) {
            my_rb->sync();
            rb_sync_ctr = 0;
        }
    }
        
    void tracker_loop_impl () {
        while (!thr_exit.load()) {
            rr_tracker_consume();
        }
    }

    static void tracker_loop (kvstore* target) {
        pthread_setname_np(pthread_self(), "kv_tracker");
        target->tracker_loop_impl();
    }

    /* Local slot and opbuf allocation */ 
    using slot_set = uset<size_t, 64>;
    std::mutex slot_alloc_lock;
    std::vector<slot_set> free_slots;
    std::mutex opbuf_alloc_lock;
    std::condition_variable opbuf_alloc_cv;
    std::vector<slot_set> free_opbufs;
    // tracks the first set in the vector that is non-empty
    size_t min_pop_slot = 0;
    size_t min_pop_opbuf = 0;
    // number of slots in use
    size_t local_count = 0;
    size_t local_obcnt = 0;
    static constexpr size_t MAX_OPBUF = 8192;
    static constexpr size_t ALLOC_NOTIFY_THRESH = 64;

    // we use the same methods to allocate store slots and opbuf slots
    static size_t bitset_alloc (std::vector<slot_set>& bits, std::mutex& lock, 
            size_t& min_pop, size_t& local_cnt, std::condition_variable* wait_cv) 
    {
        std::unique_lock ulock(lock);
        do {
            for (size_t i = min_pop; i < bits.size(); ++i) {
                if (!bits[i].empty()) { // min_pop can be wrong
                    size_t j = *(bits[i].begin());
                    bits[i].remove(j);
                    if (bits[i].empty()) {
                        min_pop = i+1;
                    }
                    assert(j < 64);
                    size_t idx = i*64 + j;
                    ++local_cnt;
                    ulock.unlock();
                    return idx;
                }
            }
            
            if (wait_cv) {
                wait_cv->wait(ulock);
            } else {
                throw std::runtime_error("Store exhausted!");
            }
        } while (1);
    }

    static void bitset_free(size_t idx, std::vector<slot_set>& bits,
            std::mutex& lock, size_t& min_pop, size_t& local_cnt,
            std::condition_variable* wait_cv)
    {
        lock.lock();
        size_t i = idx / 64;
        size_t j = idx % 64;
        assert(!bits[i].contains(j) && "Double free!");
        bits[i].insert(j);
        size_t curr_cnt = --local_cnt;
        if (i < min_pop) min_pop = i;
        lock.unlock();
        if (curr_cnt >= (bits.size() * 64) - ALLOC_NOTIFY_THRESH && wait_cv) {
            wait_cv->notify_one();
        }
    }

    size_t get_slot () {
        return bitset_alloc(free_slots, slot_alloc_lock,
                            min_pop_slot, local_count, NULL);
    }

    void put_slot(size_t idx) {
        bitset_free(idx, free_slots, slot_alloc_lock,
                    min_pop_slot, local_count, NULL);
    }
    
    void slot_reset (size_t idx) {
        memset((void*) &local_store[idx], 0, sizeof(kvent));
        put_slot(idx);
    }

    /* Try to read a tracker from the given rb and apply it to the index */
    bool consume_tracker (uint32_t sender, ringbuffer* rb) {
        assert(sender != my_id);
        ringbuffer::rb_sge sge;
        size_t wait_slot;
        // this also updates the ack field used by tracker waiters
        if (!rb->read_head(sge, &wait_slot, true)) {
            return false;
        }
        tracker_ent* ent_pt = (tracker_ent*) sge.first;
        auto ent = std::make_optional(*ent_pt);
        bool early_free = false;

        switch(ent->type) {
        case MAP_OP_INSERT: {
            bool ins = set_key(ent->key, ent->loc);
            assert(ins);
            ri_lock.lock_shared();
            remotes.at(sender)->inc_keycount();
            ri_lock.unlock_shared();
            DPRINTF("kvstore: remote %u inserted key %lu at index %u",
                    sender, ent->key, ent->loc.idx);
            break;
        }
        case MAP_OP_DELETE: {
            remove_key(ent->key);
            if (ent->loc.host != my_id) {
                ri_lock.lock_shared();
                remotes.at(ent->loc.host)->dec_keycount();
                ri_lock.unlock_shared();
            }
            DPRINTF("kvstore: remote %u deleted key %lu at index %u host %u", 
                    sender, ent->key, ent->loc.idx, ent->loc.host);
            break;
        }
        case MAP_OP_DELDONE: {
            if (ent->loc.host == my_id) {
                DPRINTF("kvstore: freeing deleted slot %u", ent->loc.idx);
                put_slot(ent->loc.idx);
            }
            break;
        }
        case MAP_OP_REBAL: 
            // TODO
            assert(false);
            break;
        default:
            throw std::runtime_error("Unhandled op type in consume_tracker");
        }

        if (!early_free) rb->free((void*) ent_pt);

        return true;
    }

    /* Key locking management */
    static constexpr size_t NUM_KEY_LOCKS = 16384;
    cas_array_lock lock_mgr;

    size_t key_lock_idx(uint64_t key) {
        return key % NUM_KEY_LOCKS;
    }

    void unlock_key (uint64_t key) {
        size_t i = key_lock_idx(key);
        DPRINTF("Releasing lock %lu for key %lu", i, key);
        lock_mgr.unlock(i);
    }

    void start_lock_acq(uint64_t key, cas_array_lock::lock_req& req) 
    {
        size_t i = key_lock_idx(key);
        req = lock_mgr.lock_initiate(i);
    }   
    
    /* Map operations */
    wrid_set start_op (rdma_op& the_op, ibv_wr_opcode opcode, remote_locator rl) {
        assert(rl.host != my_id);
        assert(opcode == IBV_WR_RDMA_READ || opcode == IBV_WR_RDMA_WRITE);
        the_op.set_opcode(opcode);
        bool fence = (opcode == IBV_WR_RDMA_WRITE);
    
        ri_lock.lock_shared();
        remote_info* rem = remotes.at(rl.host);
        ri_lock.unlock_shared();

        wrid_set wrids = rem->post_op(the_op, rl, mgr(), fence);
        assert(!wrids.empty());

        return wrids;
    }
 
    wrid_set start_read (remote_locator rl, mem_ref<kvent>& dest) 
    {
        if (rl.host == my_id) {
            dest.set(local_store[rl.idx]);
            return wrid_set();
        } else {
            dest.set_shared();
            rdma_op the_op;
            the_op.add_local(&dest);
            return start_op(the_op, IBV_WR_RDMA_READ, rl);
        }
    }

    wrid_set start_write(mem_ref<kvent>& src, remote_locator rl) 
    {
        if (rl.host == my_id) {
            local_store[rl.idx] = src.get();
            return wrid_set();
        } else {
            rdma_op the_op;
            src.set_shared();
            the_op.add_local(&src); 
            return start_op(the_op, IBV_WR_RDMA_WRITE, rl);
        }
    }

    uint64_t _push_tracker(tracker_ent& trk) {
        wrid_set wrids;
        uint64_t wait_slot = 0;
        do {
            wrids |= my_rb->push_tail((void*) &trk, sizeof(tracker_ent), &wait_slot);
        } while (wrids.empty());
        return wait_slot;
    }

    void push_tracker_and_wait (tracker_ent& trk) {
        uint64_t wait_slot = _push_tracker(trk);

        while (!my_rb->slot_freed(wait_slot));
    }

    bool _try_insert (uint64_t key, const V* value, kv_comp* comp) 
    {
        assert(value);
        mem_ref<kvent> src (mgr());
        src.set(kvent(key, value));

        cas_array_lock::lock_req lr;
        start_lock_acq(key, lr);

        if (comp) {
            comp->await_lock_acq(key, lr, MAP_OP_INSERT, std::move(src));
            return true;
        } else {
            kv_comp lcomp;
            lcomp.await_lock_acq(key, lr, MAP_OP_INSERT, std::move(src));

            while (!comp_complete(lcomp)) _mm_pause();
            return lcomp.is_success();
        }
    }

    bool _try_remove (uint64_t key, kv_comp* comp) 
    {
        cas_array_lock::lock_req lr;
        start_lock_acq(key, lr);

        if (comp) {
            comp->await_lock_acq(key, lr, MAP_OP_DELETE);
            return true;
        } else {
            kv_comp lcomp;
            lcomp.await_lock_acq(key, lr, MAP_OP_DELETE);

            while (!comp_complete(lcomp)) _mm_pause();
            return lcomp.is_success();
        }
    }

    bool _try_set (uint64_t key, const V* value, kv_comp* comp) 
    {
        assert(value);
        mem_ref<kvent> src (mgr());
        src.set(kvent(key, value));

        cas_array_lock::lock_req lr;
        start_lock_acq(key, lr);

        if (comp) {
            comp->await_lock_acq(key, lr, MAP_OP_UPDATE, std::move(src)); 
            return true;
        } else {
            kv_comp lcomp;
            lcomp.await_lock_acq(key, lr, MAP_OP_UPDATE, std::move(src));

            while (!comp_complete(lcomp)) _mm_pause();
            return lcomp.is_success();
        }
    }

    // TODO: migrate this to async infra
    const std::optional<mem_ref<kvent>> _try_get (uint64_t key, kv_comp* comp) {
        wrid_set lwrids;
        mem_ref<kvent> dest (mgr());

        auto use_func = 
            [&](uint64_t key, std::optional<remote_locator> rl, wrid_set& wrids) 
        {
            if (!rl) return;
            wrids |= start_read(*rl, dest);
            lwrids = wrids;
        };

        std::optional<remote_locator> rl = std::nullopt;
        bool local_buffer = false;
        do {
            rl = get_and_use_key(key, use_func, !((bool) comp));
            if (lwrids.empty()) local_buffer = true;
            if (comp && rl && !local_buffer) { // async op, non-local
                ack_key* ack = new ack_key(mgr());
                (*ack) += lwrids;
                DPRINTF("kv_comps: Async read of key %lu awaits ack %p", key, ack);
                comp->await_ack(ack, key, MAP_OP_READ, *rl, std::move(dest));
                break;
            }
            if (!dest.get().key_match(key)) {
                DPRINTF("kvstore: sync read of local key %lu failed; being deleted",
                    key);
                rl = std::nullopt;
                break;
            }
            // an async read to a local buffer ends up being completed
            // synchronously here.
        } while (rl && (!dest.get().is_valid() || !dest.get().is_correct()));

        if (rl) {
            return std::make_optional(std::move(dest));
        } else {
            return std::nullopt;
        }
    }

    protected:
    void on_connect(uint32_t node_id, const std::vector<memory_region*>& conn_mrs,
            std::string_view arg)
    {
        assert(conn_mrs.size() == 1 && conn_mrs[0]);
        remote_info* ri = new remote_info(conn_mrs[0]);

        ri_lock.lock();
        auto emplit = remotes.try_emplace(node_id, ri);
        if (!emplit.second) {
            throw std::runtime_error("Duplicate connection!");
        }
        ri_lock.unlock();
    }

    template<class T>
    static bool vec_contains(const std::vector<T>& vec, const T& item) {
        for (const auto& t : vec) {
            if (&t == &item) return true;
        }
        return false;
    }

    public:
    kvstore(channel* parent, std::string name, manager& cm,
                            size_t np, size_t max_items, size_t tcount) :
        channel(parent, name, cm, expect_num(np-1)),
        max_threads(tcount),
        num_peers(np),
        trackers(this, "tracker", NUM_TRACKER_SLOTS, false,
                    cm, expect_inherit(this)),
        my_rb(trackers.rb_at(my_id)),
        free_slots( max_items / 64 + ((max_items % 64) ? 1 : 0)), 
        free_opbufs( MAX_OPBUF / 64 + ((MAX_OPBUF % 64) ? 1 : 0)),
        lock_mgr(this, "locks", NUM_KEY_LOCKS, num_peers, max_threads+1, cm)
    {
        assert(max_items <= UINT_MAX);
        store_mr = mgr().mr_alloc(name + ".store", 0, max_items * sizeof(kvent));
        local_store = (kvent*) store_mr->get_vaddr();
        channel::request_remote_mr(name + ".store", 0);

        for (auto& set : free_slots) {
            set.set_all();
        }
        for (auto& set : free_opbufs) {
            set.set_all();
        }

        channel::join();
    }
    kvstore(std::string name, manager& cm, size_t np, size_t max_items, size_t tcount) :
        kvstore(NULL, name, cm, np, max_items, tcount) {}

    ~kvstore () {
        thr_exit.store(true);
        trk_thread.join();
        
        delete store_mr;
        for (auto& kv : remotes) {
            delete kv.second;
        }
    }

    void launch_tracker () {
        trk_thread = std::thread(tracker_loop, this);
    }   

    bool comp_complete (kv_comp& c) {
        assert(!c.is_done());
        if (comp_op_ready(c)) {
            if (c.await.index() == 2) {
                do_lock_acq_comp_op(c);
            } else {
                do_comp_op(c);
            }
        }
        return c.is_done();
    }
        
    bool try_insert (uint64_t key, const V* value) {
        return _try_insert(key, value, NULL, NULL);
    }

    void async_try_insert (uint64_t key, const V* value, kv_comp& comp) 
    {
        if (!_try_insert(key, value, &comp)) {
            comp.mark_failed();
        }
    }

    bool try_set(uint64_t key, const V* value) {
        return _try_set(key, value, NULL);
    }

    void async_try_set(uint64_t key, const V* value, kv_comp& comp) {
        if (!_try_set(key, value, &comp)) {
            comp.mark_failed();
        }
    }
    
    void set (uint64_t key, const V* value) {
        bool done = false;
        do {
            // try_insert fails only if the key is present,
            // and try_set only fails if the key is missing
            done = _try_insert(key, value, NULL);
            if (!done) {
                done = try_set(key, value);
            }
        } while (!done);
    }

    std::optional<mem_ref<kvent>> get (uint64_t key) {
        return _try_get(key, NULL);
    }

    void async_get (uint64_t key, kv_comp& comp) {
        if (!_try_get(key, &comp)) {
            comp.mark_failed();
        }
    }

    bool try_remove (uint64_t key) {
        return _try_remove(key, NULL, NULL);
    }

    void async_try_remove(uint64_t key, kv_comp& comp) 
    {
        if (!_try_remove(key, &comp)) {
            comp.mark_failed();
        }
    }

    void remove (uint64_t key) {
        if (!try_remove(key)) {
            throw std::runtime_error("Trying to delete nonexistent key!");
        }
    }

};    

} // namespace loco

#endif // _LOCO_KVSTORE_H_
