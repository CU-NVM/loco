/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "loco.h"
#include <pthread.h>

namespace loco {

class cas_array_lock : public channel {
    struct remote_info {
        uint32_t id = 0;
        /* The buffer holding this remote's set of hosted ticket values.
         * Should have num_locks / num_remotes entries. */
        memory_region* tickets = NULL;
        /* The buffer holding this remote's set of now_serving values.
         * Should have num_locks / num_remotes entries. */
        memory_region* serving = NULL;
    };

    std::mutex remote_info_lock;
    std::vector<remote_info> remotes;
    std::vector<spinlock> holder_locks;
    std::vector<spinlock> stat_locks;
    std::vector<uint64_t> my_tickets;
    static constexpr size_t MAX_LOCAL_REQ = 64;
    struct alignas(64) req_info_t {
        size_t pending = 0;
        size_t done = 0;
    };
    std::vector<req_info_t> req_info;

    void add_op_ack (const rdma_op& op, ack_key* ack) {
        static thread_local mem_ref_deleter del_mgr;
        del_mgr.add_op_ack(mgr(), op, ack);
    }

    rdma_op ticket_req_op (size_t idx) {
        size_t rem = idx % remotes.size(); 
        size_t loc = idx / remotes.size();
        uint64_t r_off = loc * sizeof(uint64_t);
        
        mem_ref<uint64_t> dest (mgr());
        rdma_op fai_op;
        fai_op.make_fai(dest, remotes[rem].tickets, r_off, 1);
        return fai_op;
    }

    rdma_op ticket_wait_op(size_t idx) {
        size_t rem = idx % remotes.size(); 
        size_t loc = idx / remotes.size();
        uint64_t r_off = loc * sizeof(uint64_t);

        mem_ref<uint64_t> dest (mgr());
        rdma_op wait_op;
        wait_op.make_read(dest, remotes[rem].serving, r_off);
        return wait_op;
    }

    rdma_op ticket_rel_op (size_t idx) {
        size_t rem = idx % remotes.size(); 
        size_t loc = idx / remotes.size();
        uint64_t r_off = loc * sizeof(uint64_t);

        uint64_t next_ticket = my_tickets[idx] + 1;
        mem_ref<uint64_t> src (mgr());
        src.get() = next_ticket;

        rdma_op rel_op;
        rel_op.make_write(src, &remotes[rem].serving, &r_off, 1); 
        return rel_op;
    }

    public:
    class lock_req {
        friend cas_array_lock;
        size_t idx;
        static constexpr size_t MAX_EBO = 8192;
        size_t ebo = 0;
        bool net_requestor;
        ack_key* ack;
        rdma_op req_op;
        rdma_op wait_op;
        bool have_ticket = false;

        lock_req(size_t i) 
            : idx(i), net_requestor(false), ack(NULL) {}
        lock_req(size_t i, ack_key* a, const rdma_op& r_op, const rdma_op& w_op)
            : idx(i), net_requestor(true), ack(a), 
                req_op(r_op), wait_op(w_op)
        { assert(ack); }
        
        public:
        // the default case is designed to trigger an assertion
        // if passed to lock_complete
        lock_req() : net_requestor(false), ack((ack_key*) 1ul) {}
    };

    private:
    lock_req request (size_t idx, bool take_holder) {
        ack_key* ack = new ack_key(mgr());
        rdma_op ops[2]; // [0] = req_op, [1] = wait_op
        // if take_holder is false, the caller already holds it.
        if (take_holder) holder_locks[idx].lock();
        ops[0] = ticket_req_op(idx);
        ops[1] = ticket_wait_op(idx);
        *ack += mgr().post_rdma_multi(ops, 2);
        DPRINTF("array_lock: Initiated net req for key %lu with ack %p",
            idx, ack);
        return lock_req(idx, ack, ops[0], ops[1]); 
    }

    bool try_net_acq(lock_req& lr) {
        assert(lr.net_requestor && lr.have_ticket && lr.ack->is_done());
        mem_ref<uint64_t> now_serving = lr.wait_op.get_ref<uint64_t>(0);
        uint64_t serv = now_serving.get();
        uint64_t mytick = my_tickets[lr.idx];
        assert(serv <= mytick);
        DPRINTF("array_lock: queried lock %lu, serving %lu, wait for %lu",
                    lr.idx, serv, mytick);
        if (serv == mytick) {
            lr.wait_op.free_owned_refs(mgr());
            delete lr.ack;
            ++req_info[lr.idx].done;
            return true;
        } else {
            lr.ack->reset();
            lr.ebo = 0; // reset backoff each time we start a new read
            *(lr.ack) += mgr().post_rdma(lr.wait_op);
            return false;
        }
    }

    bool try_local_acq(lock_req& lr) {
        if (!holder_locks[lr.idx].try_lock()) return false;

        stat_locks[lr.idx].lock();
        assert(req_info[lr.idx].done <= MAX_LOCAL_REQ);
        if (req_info[lr.idx].done == MAX_LOCAL_REQ) {
            // max local requests reached, release the lock to the network
            // and transform this requestor into the net requestor.
            // the pending count does not change.
            DPRINTF("array_lock: reached max local req for idx %lu with %lu waiters",
                lr.idx, req_info[lr.idx].pending);
            net_release(lr.idx);
            lr = request(lr.idx, false);
            stat_locks[lr.idx].unlock();
            return false;
        } else {
            ++req_info[lr.idx].done;
            stat_locks[lr.idx].unlock();
            return true;
        }
    }

    void net_release(size_t idx) {
        rdma_op rel_op = ticket_rel_op(idx);
        ack_key* ack = new ack_key(mgr());
        (*ack) += mgr().post_rdma(rel_op);
        add_op_ack(rel_op, ack);
        req_info[idx].done = 0;
    }

protected:
    void on_connect(uint32_t node_id, const std::vector<memory_region*>& conn_mrs,
            std::string_view arg) override
    {
        assert(conn_mrs.size() == 2);
        remote_info_lock.lock();
        assert(!remotes[node_id].tickets && !remotes[node_id].serving);
        remotes[node_id].id = node_id;
        remotes[node_id].tickets = conn_mrs[0];
        remotes[node_id].serving = conn_mrs[1];
        remote_info_lock.unlock();
    }

public:
    cas_array_lock(channel* parent, std::string name, size_t num_locks,
            size_t num_hosts, size_t num_thr, manager& cm,
            bool devmem = true) :
        channel(parent, name, cm, expect_num(num_hosts-1)),
        remotes(num_hosts),
        holder_locks(num_locks), stat_locks(num_locks),
        my_tickets(num_locks), req_info(num_locks)
    {
        size_t num_local_tickets = num_locks / num_hosts;
        if (my_id < num_locks % num_hosts) ++num_local_tickets;
        size_t size_local_tickets = num_local_tickets * sizeof(uint64_t);

        remotes[my_id].id = my_id;
        if (devmem) {
#ifdef LOCO_DEVMEM
            remotes[my_id].tickets = mgr().mr_alloc(name + ".tickets", 
                    memory_region::MR_FLAG_DEVMEM, size_local_tickets);
            mgr().fill_devmem(remotes[my_id].tickets, 0);

            remotes[my_id].serving = mgr().mr_alloc(name + ".serving",
                    memory_region::MR_FLAG_DEVMEM, size_local_tickets);
            mgr().fill_devmem(remotes[my_id].serving, 0);
#else
            throw std::runtime_error("Device memory support not enabled");
#endif       
        } else {
            remotes[my_id].tickets = mgr().mr_alloc(name + ".tickets",
                    0, size_local_tickets);
            memset(remotes[my_id].tickets->get_vaddr(), 
                         0, size_local_tickets);

            remotes[my_id].serving = mgr().mr_alloc(name + ".serving",
                    0, size_local_tickets);
            memset(remotes[my_id].serving->get_vaddr(), 
                         0, size_local_tickets);
        }

        remotes[my_id].tickets->enable_loopback(mgr());
        remotes[my_id].serving->enable_loopback(mgr());

#ifdef LOCO_DEVMEM
        uint32_t rflags = (devmem) ? memory_region::MR_FLAG_DEVMEM : 0;
#else
        uint32_t rflags = 0;
#endif

        channel::request_remote_mr(name + ".tickets", rflags);
        channel::request_remote_mr(name + ".serving", rflags);
        channel::join();
    }

#ifdef LOCO_DEVMEM
    // alternate constructor that uses all available devmem
    cas_array_lock(channel* parent, std::string name,
        manager& cm, size_t num_hosts, size_t num_thr) :
            cas_array_lock(parent, name, 
                ((cm.dm_avail() / (2*sizeof(uint64_t))) * num_hosts),
                num_hosts, num_thr, cm, true)
        {}
#endif

    size_t num_locks() const {
        return stat_locks.size();
    }

    /* NOTE: Once a lock request is initiated, it should be regularly
     * checked for completion. Once it is this node's turn, no other node can
     * acuquire the lock until it does (and no secondary local requestor
     * can acquire it until it is acquired by the primary requestor). */
    lock_req lock_initiate (size_t idx) {
        if (idx >= stat_locks.size()) {
            throw std::runtime_error("Lock index out of range!");
        }
        stat_locks[idx].lock();
        uint64_t local_waiters = req_info[idx].pending++;
        DPRINTF("array_lock: decoupled request for lock %lu, with %lu other waiters",
                    idx, local_waiters);
        if (local_waiters == 0) {
            lock_req lr = request(idx, true);
            stat_locks[idx].unlock();
            return lr;
        } else {
            stat_locks[idx].unlock();
            return lock_req(idx);
        }
    }

    bool lock_complete(lock_req& lr) {
        // only try to acquire if backoff value is a power of two, or zero
        size_t ebo = lr.ebo++;
        if (!(ebo & (ebo - 1))) {
            // NOTE: putting this here requires MAX_EBO to be a power of two!
            if (ebo == lock_req::MAX_EBO) lr.ebo = 0;
            if (lr.net_requestor) {
                if (!lr.ack->is_done()) {
                    return false;
                } else {
                    if (!lr.have_ticket) {
                        mem_ref<uint64_t> ticket = 
                            lr.req_op.get_owned_ref<uint64_t>(mgr(), 0);
                        my_tickets[lr.idx] = ticket.get();
                        DPRINTF("array_lock: Completed req for idx %lu, got ticket %lu",
                            lr.idx, my_tickets[lr.idx]);
                        lr.have_ticket = true;
                    }
                    return try_net_acq(lr);
                }
            } else {
                assert(!lr.ack);
                return try_local_acq(lr);
            }
        } else {
            return false;
        }
    }

    template <class WaitFuncType>
    void lock (size_t idx, WaitFuncType wait_func) {
        if (idx >= stat_locks.size()) {
            throw std::runtime_error("Lock index out of range!");
        }
        stat_locks[idx].lock();
        uint64_t local_waiters = req_info[idx].pending++;
        lock_req lr;
        if (local_waiters == 0) {
            lr = request(idx, true);
            stat_locks[idx].unlock();
            DPRINTF("array_lock: net_req lock %lu", idx);
        } else {
            stat_locks[idx].unlock();
            DPRINTF("array_lock: local_req lock %lu", idx);
            lr = lock_req(idx);
        }
        while (!lock_complete(lr)) {
            wait_func();
        }
    }

    void lock(size_t idx) {
        lock(idx, []{});
    }

    void unlock(size_t idx) {
        if (idx >= stat_locks.size()) {
            throw std::runtime_error("Lock index out of range!");
        }
        stat_locks[idx].lock();
        uint64_t local_waiters = req_info[idx].pending--;
        if (local_waiters == 1) {
            net_release(idx);
            DPRINTF("array_lock: released lock %lu to the network (ticket %lu)",
                    idx, my_tickets[idx]);
        } else {
            DPRINTF("array_lock: released lock %lu locally, %lu other waiters",
                    idx, local_waiters);
        }
        stat_locks[idx].unlock();
        holder_locks[idx].unlock();
    }

};

} // namespace loco
