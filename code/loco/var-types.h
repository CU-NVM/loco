#pragma once
/*
Copyright (c) 2018, IMDEA Software Institute, Madrid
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
#include <type_traits>
#include <byteswap.h>
#include "region-types.h"

namespace loco {

const size_t X86_ATOMIC_WRITE_SIZE = 8;

// RoCE (ConnectX-4) returns results in network byte order
// IB (Qlogic) returns results in host byte order
// Note that the result buffer remains in the byte order it's written,
// and is transformed when read by the user.

#define NETWORK_ORDER_ATOMICS
#ifdef NETWORK_ORDER_ATOMICS
#define ATOMIC_HOSTORDER(x) bswap_64(x)
#else
#define ATOMIC_HOSTORDER(x) (x)
#endif

// Represents a uint64_t with a single primary value at the 'host'
// and copies at each other participant -- but unlike owned_var,
// writable by everyone. Supports FAI,CAS,read,write
class atomic_var : public channel {
    using atomic_t = uint64_t;

    // the host MR has the following fields:
    // [0]: the primary value everyone syncs on
    // [1]: result buffer
    static constexpr size_t HOST_MR_SIZE = 2*sizeof(atomic_t);
    // nonhost MRs have the following fields:
    // [0]: result copy, direct target of reads and secondary target of atomic ops
    // [1]: result buffer, direct target of atomic ops
    static constexpr size_t NONHOST_MR_SIZE = 2*sizeof(atomic_t);

    uint32_t host_id;
    memory_region* host_mr = NULL;
    memory_region* my_mr = NULL;
    mem_ref<atomic_t> at_mem;
    rdma_op at_op;
    mem_ref<atomic_t> rw_mem;
    rdma_op rw_op;

    /* common setup of the operation objects */
    void op_init () {
        assert(host_mr && my_mr);
        // the destination is always the first word in the host MR
        uint64_t dest_off = 0;
        // the result buffer is the second word in both host and nonhost MRs
        uint64_t result_off = 1*sizeof(atomic_t);
        at_op.make_fai(at_mem, host_mr, dest_off, 1); 

        // normal reads and writes go directly to the result copy on nonhost MRs
        // (hosts do not use RDMA reads and writes to access the value)
        rw_op.make_write(rw_mem, &host_mr, &dest_off, 1); 
    }

    /* Set the local value copy. */
    void store_local (atomic_t v) {
         rw_mem.set(v);
    }

    public:
    wrid_set post_fetch_add (atomic_t inc) {
        at_op.set_opcode(IBV_WR_ATOMIC_FETCH_AND_ADD);
        at_op.set_compadd(inc);
        return mgr().post_rdma(at_op);
    }
/*
    wrid_set post_compare_exchange (atomic_t expected, atomic_t desired) {
        return manager().post_atomic(&op_dest, host_mr, host_mr->buf, expected, desired, RDMA_CAS);
    }
*/
    wrid_set post_store_host (atomic_t v) {
        store_local(v);
        wrid_set wrids;
        if (my_id != host_id) {
            rw_op.set_opcode(IBV_WR_RDMA_WRITE);
            wrids |= mgr().post_rdma(rw_op, true);
        }
        return wrids;
    }

    wrid_set post_load_host () {
        wrid_set wrids;
        if (my_id == host_id) return wrids; // no-op for host

        rw_op.set_opcode(IBV_WR_RDMA_READ);
        wrids |= mgr().post_rdma(rw_op);
        return wrids;
    }

    /* Load the local copy. */
    atomic_t load_local () const {
        return rw_mem.get();
    }

    /* Load the local result field, and transform it to host byte order. */
    atomic_t load_result () const {
        return ATOMIC_HOSTORDER(at_mem.get());
    }

    
protected:
    void on_connect(uint32_t node_id, const std::vector<memory_region*>& conn_mrs,
            std::string_view arg) override 
    {
        assert(arg.empty());
        if (my_id != host_id && node_id == host_id) {
            assert(!host_mr);
            assert(conn_mrs.size() == 1);
            host_mr = conn_mrs.front();
            assert(host_mr->get_size() == HOST_MR_SIZE);

            op_init();
        }
    }

    static memory_region* create_my_mr(manager& cm, uint32_t m_id, uint32_t h_id,
            const std::string& mr_name) 
    {
        memory_region* my_mr = NULL;
        if (m_id == h_id) {
            my_mr = cm.mr_alloc(mr_name, 0, HOST_MR_SIZE, alignof(atomic_t));
        } else {
            my_mr = cm.mr_alloc(mr_name, 0, NONHOST_MR_SIZE, alignof(atomic_t));
        }
        assert(my_mr);
        return my_mr;
    }
        
public:
    atomic_var(channel* parent, std::string name, uint32_t h, manager& cm,
                atomic_t iv, expect_info exp) :
        channel(parent, name, cm, exp), host_id(h),
        my_mr(create_my_mr(cm, my_id, host_id, get_name())), 
        // see op_init for the descriptions of these offsets
        at_mem(my_mr, sizeof(atomic_t)), rw_mem(my_mr, 0)
    { 
        if (my_id == host_id) {
            host_mr = my_mr;
            host_mr->enable_loopback(mgr());
            op_init();
        } else {
            node_set prov;
            prov.insert(host_id);
            channel::request_remote_mr(get_name(), prov, 0);
        }
        store_local(iv);
        channel::join();
    }
            
    atomic_var(channel* parent, uint32_t h, manager& cm, atomic_t iv) :
        atomic_var(parent, "atomic", h, cm, iv, expect_inherit(parent)) {}
    atomic_var(std::string name, uint32_t h, manager& cm, atomic_t iv, expect_info exp) :
        atomic_var(NULL, name, h, cm, iv, exp) {}

    atomic_t fetch_add (atomic_t inc) {
        ack_key ack (mgr());
        wrid_set wrids = post_fetch_add(inc);
        assert(!wrids.empty());
        ack += wrids;
        ack.wait();
        return load_result();
    }
/*
    bool compare_exchange(atomic_t& expected, atomic_t desired) {
        ack_key ack;
        ack += post_compare_exchange(expected, desired);
        ack.wait();

        bool succ = (load_local() == expected);
        if (!succ) expected = load_local();

        return succ;
    }
*/
    atomic_t load () {
        ack_key ack (mgr());
        ack += post_load_host();
        ack.wait();
        return load_local();
    }    

    void store(atomic_t v) {
        ack_key ack(mgr());
        ack += post_store_host(v);
        ack.wait();
    }

    ~atomic_var () {
        delete my_mr;
    }
};

/* volatile memcpy implementation */
#define _DNAME(pt) dmem_##pt
#define DNAME(pt) _DNAME(pt)
#define _SNAME(pt) smem_##pt
#define SNAME(pt) _SNAME(pt)

#define COPY_AS(pt1, pt0) \
        const volatile pt1 * SNAME(pt1)  = (const volatile pt1*) SNAME(pt0); \
        volatile pt1 * DNAME(pt1) = (volatile pt1*) DNAME(pt0); \
    do { \
        while (z >= sizeof(pt1)) { \
            *(DNAME(pt1)++) = *(SNAME(pt1)++); \
            z -= sizeof(pt1); \
        } \
    } while (0)

template<class T>
void vmemcpy(const volatile T* SNAME(T), volatile T* DNAME(T)){
    size_t z = sizeof(T);
    COPY_AS(uint64_t, T);
    COPY_AS(uint32_t, uint64_t);
    COPY_AS(uint16_t, uint32_t);
    COPY_AS(uint8_t, uint16_t);
}

const unsigned MAX_CTR_VAR_SIZE = RDMA_ATOMIC_WRITE_SIZE - 2*sizeof(uint32_t);

template <class T>
class owned_var : public channel {
    
	/*static_assert(sizeof(T) <= MAX_OWNED_VAR_SIZE,
	 "owned var types must be atomically writeable on RDMA");*/

    /* Hash-based atomicity for types larger than machine and RDMA atomicity */
	class chk_atomic_inner {
        struct _inner {
		    T value;
		    std::atomic<uint32_t> checksum;
        };
        volatile _inner* cdat;

    public:
        
        static constexpr size_t mr_size() {
            return sizeof(T) + sizeof(uint32_t);
        }

        // TODO: skip calculating CRC if stable
        inline T load () const {
            volatile T* ptr = (&cdat->value);
            T val;
                while (!try_load(&val));
            return val;
        }
        
        bool try_load (T* val) {
            uint32_t lchk, rchk, old_lchk = 1;
            vmemcpy(ptr,val);
            rchk = cdat->checksum.load();
            lchk = crc32(val);
            if (lchk == rchk) return true;
            if (lchk != old_lchk) {
                DPRINTF("crc: got crc %x expecting %x", lchk, rchk);
                old_lchk = lchk;
            }
            return false;
        }
            
        inline void store (const T v) {
            vmemcpy(&v, &cdat->value);
        }
    
        inline void push_notify() {
            uint32_t chk = crc32(&cdat->value);
            DPRINTF("crc: set new crc %x", chk);
            cdat->checksum.store(chk);
        }

        inline void push_broadcast_notify() {
            push_notify();
        }
            
        chk_atomic_inner(void* v) {
            cdat = (volatile _inner*) v;
            cdat->checksum.store(crc32(&cdat->value));
            DPRINTF("crc: initial crc %x", cdat->checksum.load());
        }

        volatile T* ptr() {
            return &cdat->value;
        }

	};
    
    /* Counter-based atomicity for types larger than machine atomicity
        but smaller than RDMA atomicity */
	class ctr_atomic_inner {
        struct _inner {
		    std::atomic<uint32_t> hdr;
            T value;
		    std::atomic<uint32_t> ftr;
        };
        volatile _inner* cdat;
        uint32_t last_broadcast = 0;

    public:
        
        static constexpr size_t mr_size() {
            return sizeof(T) + 2*sizeof(uint32_t);
        }

        inline T load () const {
            T val;
            while(!try_load(&val));
            return val;
        }

        bool try_load (T* val) {
            volatile T* ptr = (&cdat->value);
            uint32_t hdr, ftr;
            hdr = cdat->hdr.load();
            ftr = cdat->ftr.load();
            if (hdr != ftr) return false;
            vmemcpy(ptr,&val);
            return true;
        }

        inline void store (const T v) {
            vmemcpy(&v, &cdat->value);
        }
    
        inline void push_notify() {
            uint32_t ctr = cdat->hdr.fetch_add(1);
            cdat->ftr.store(ctr);
            if (ctr == last_broadcast) 
                throw std::runtime_error("Must broadcast once every 2^32 pushes");
        }

        inline void push_broadcast_notify() {
            uint32_t ctr = cdat->hdr.load(std::memory_order_relaxed) + 1;
            cdat->hdr.store(ctr, std::memory_order_relaxed);
            cdat->ftr.store(ctr, std::memory_order_relaxed);
            last_broadcast = ctr;
        }    
            
        ctr_atomic_inner(void* v) {
            cdat = (volatile _inner*) v;
            cdat->hdr.store(0);
            cdat->ftr.store(0);
        }

        volatile T* ptr() {
            return &cdat->value;
        }

	};

    /* If the type is small enough for x86 hardware atomicity
     * (std::atomic<T>::is_always_lock_free == true)
     * then atomicity is guaranteed wrt the PCI bus 
     */
    class cpu_atomic_inner {
        volatile std::atomic<T>* _inner;

    public:
        static constexpr size_t mr_size() { return sizeof(T); }

        inline T load() const {
            return _inner->load();
        }

        bool try_load (T* val) const {
            *val = load();
            return true;
        }

        inline void store (const T v) {
            _inner->store(v);
        }

        /* we cannot get a pointer to the "real value" inside an atomic
         * (in a portable and maintainable way), and there is no gain anyway
         * in using a pointer to access the value instead of load/store, if
         * the value is the width of a pointer or less. 
         */
        volatile T* ptr () {
            // TODO: this doesn't actually work, but making it correct
            // causes any compilation of the class to fail
            static_assert("you cannot call my_ptr() on a machine-width owned_var");
        }
            
        inline void push_notify() {}
        inline void push_broadcast_notify() {}
        
        cpu_atomic_inner(void* v) {
            _inner = new (v) std::atomic<T>;
        }
    };
    
    /* cpu atomic if supported, else ctr atomic if it fits in a cache line, else chk */
    using inner = typename std::conditional<std::atomic<T>::is_always_lock_free,
        cpu_atomic_inner, typename std::conditional<sizeof(T) <= MAX_CTR_VAR_SIZE,
        ctr_atomic_inner, chk_atomic_inner>::type>::type;

	owned_region region;
	inner in;

public:

	owned_var(channel* parent, std::string name, uint32_t owner,
                    manager& manager, expect_info exp) :
         channel(parent,name,manager,exp),
         region(this,owned_var<T>::inner::mr_size(),owner,manager),
         in ((void*) region.buffer())
     {
        channel::join();
     }
    owned_var(channel* parent, uint32_t owner, manager& manager) :
        owned_var(parent, "ovr", owner, manager, channel::expect_inherit(parent)) {}
    owned_var(std::string name, uint32_t owner, manager& manager, expect_info exp) :
        owned_var(NULL, name, owner, manager, exp) {}
    
	inline T load() const {
		return in.load();
	}

    inline std::optional<T> try_load() const {
        std::optional<T> val (std::in_place_t);
        if (!try_load(&*val)) {
            return std::nullopt;
        } else return val;
    }

    inline volatile T* ptr() {
        region.check_is_owner(true);
        return in.ptr();
    }

    /* This is needed when updates will not be pushed across the network
     * (e.g. the key_lock) */
    void notify_update() {
        region.check_is_owner(true);
        in.push_notify();
    }

	inline void store(const T& val) {
        region.check_is_owner(true);
        in.store(val);
	}

	inline wrid_set push_broadcast() {
        in.push_broadcast_notify();
		return region.push_broadcast();
	}

    inline wrid_set push_broadcast_fence() {
        in.push_broadcast_notify();
        return region.push_broadcast_fence();
    }

	inline wrid_set push(uint32_t node_id) {
        in.push_notify();
		return region.push(node_id);
	}

    inline wrid_set pull() {
        return region.pull();
    }

    ~owned_var() {}
};

template <class T>
class sst_var : public channel{
    std::unordered_map<uint32_t, owned_var<T>*> rows;
    owned_var<T>* my_row;

public:

    typename std::unordered_map<uint32_t,owned_var<T>*>::const_iterator cbegin() const {
        return rows.cbegin();
    }
    typename std::unordered_map<uint32_t,owned_var<T>*>::const_iterator cend() const {
        return rows.cend();
    }

    size_t size() const {
        return rows.size();
    }

    void copy_into(std::unordered_map<uint32_t,T>& out) const {
        out.clear();
        auto it = rows.cbegin();
        auto end = rows.cend();
        for(; it!=end; ++it){
            out[it->first]=it->second->load();
        }
    }

    // vectors are nicer to iterate over than maps
    void copy_into(std::vector<std::pair<uint32_t, T>>& out) const {
        out.clear();
        for (auto it = rows.cbegin(); it != rows.cend(); ++it) {
            out.push_back(std::make_pair(it->first, it->second->load()));
        }
    }

    // use this to avoid map lookups for every var access
    inline owned_var<T>* var_at (uint32_t node_id) {
        return rows.at(node_id);
    }

    inline T at(uint32_t node_id){
        return rows.at(node_id)->load();
    }

    inline T operator[](uint32_t node_id) {
        return at(node_id);
    }

    inline T mine() {
        return my_row->load();
    }

    inline volatile T* my_ptr() {
        return my_row->ptr();
    }

    inline void store_mine(const T val) {
        return my_row->store(val);
    }

    sst_var(channel* parent, std::string name, manager& cm, expect_info exp):
            channel(parent,name,cm,exp)
    {
        my_row = rows[my_id] = new owned_var<T>(this,"row" + to_string(my_id),
                                                my_id, cm, channel::expect_inherit(this));
        channel::join();
    }
    sst_var(channel* parent, manager& cm) :
        sst_var(parent, "sst", cm, channel::expect_inherit(parent)) {}
    sst_var(std::string name, manager& cm, expect_info exp) :
        sst_var(NULL, name, cm, exp) {}

    // Push local changes to the buffer to all
    // subscribers.
    inline wrid_set push_broadcast(){
        return my_row->push_broadcast();
    }
    inline wrid_set push_broadcast_fence(){
        return my_row->push_broadcast_fence();
    }

    // Push local changes to the buffer to a single subscriber
    inline wrid_set push(uint32_t node_id){
        return my_row->push(node_id);
    }

    inline wrid_set pull(uint32_t node_id) {
        return rows.at(node_id)->pull();
    }

    // pull remote changes for each row, except our own
    wrid_set pull_all() {
        wrid_set wrids;
        for (auto& row : rows) {
            if (row.first == my_id) continue;
            wrids |= row.second->pull();
        }
        return wrids;
    }

    // TODO: release children
    ~sst_var() noexcept(false) override {
        for (auto it = rows.begin(); it != rows.end(); ++it) {
            delete it->second;
        }
    }

    protected:
    void on_join_request(uint32_t node_id, std::string_view args) override {
        owned_var<T>* row = new owned_var<T>(this, "row" + to_string(node_id),
            node_id, mgr(), channel::expect_inherit(this));
        rows[node_id] = row;
    } 
};

} // namespace loco

