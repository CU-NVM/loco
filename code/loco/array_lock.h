/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "loco.h"
#include <pthread.h>

namespace loco {

class array_lock : public channel {
    struct remote_info {
        uint32_t id = 0;
        /* The buffer holding this remote's set of hosted ticket values.
         * Should have num_locks / num_remotes entries. */
        memory_region* tickets = NULL;
        /* The buffer storing this remote's copies of released ticket values
         * for each lock. Should have num_locks * num_remotes entries. */
        memory_region* releases = NULL;
    };

    std::mutex remote_info_lock;
    std::vector<remote_info> remotes;
    std::vector<std::mutex> holder_locks;
    std::vector<spinlock> stat_locks;
    std::vector<size_t> req_counts;
    std::vector<uint64_t> my_tickets;

    void add_op_ack (const rdma_op& op, ack_key* ack) {
        static thread_local mem_ref_deleter del_mgr;
        del_mgr.add_op_ack(mgr(), op, ack);
    }

    rdma_op ticket_get_op (size_t idx) {
        size_t rem = idx % remotes.size(); 
        size_t loc = idx / remotes.size();
        uint64_t r_off = loc * sizeof(uint64_t);
        uint64_t len = sizeof(uint64_t);
        
        mem_ref<uint64_t> dest (mgr());
        rdma_op fai_op;
        fai_op.make_fai(dest, remotes[rem].tickets, r_off, 1);
        return fai_op;
    }

    rdma_op ticket_rel_op (size_t idx) {
        uint64_t rel_ticket = my_tickets[idx];
        mem_ref<uint64_t> src (mgr());
        src.get() = rel_ticket;

        rdma_op rel_op;
        rel_op.add_local(&src);
        rel_op.set_opcode(IBV_WR_RDMA_WRITE);

        // NOTE: this assumes contiguous IDs!
        uint64_t r_idx = (idx * remotes.size()) + my_id;
        uint64_t r_off = r_idx * sizeof(uint64_t); 
        for (size_t i = 0; i < remotes.size(); ++i) {
            if (i == my_id) continue;
            rel_op.add_remote(remotes[i].releases, r_off);
        }
        return rel_op;
    }

    public:
    class lock_req {
        friend array_lock;
        size_t idx;
        bool net_requestor;
        ack_key* ack;
        rdma_op req_op;

        lock_req(size_t i) 
            : idx(i), net_requestor(false), ack(NULL) {}
        lock_req(size_t i, ack_key* a, const rdma_op& op)
            : idx(i), net_requestor(true), ack(a), req_op(op) { assert(ack); }
        
        public:
        // the default case is designed to trigger an assertion
        // if passed to lock_complete
        lock_req() : net_requestor(false), ack((ack_key*) 1ul) {}
    };

    private:
    lock_req request (size_t idx) {
        holder_locks[idx].lock();
        rdma_op get_op = ticket_get_op(idx);
        ack_key* ack = new ack_key(mgr());
        *ack += mgr().post_rdma(get_op);
        DPRINTF("array_lock: Initiated net req for key %lu with ack %p",
            idx, ack);
        return lock_req(idx, ack, get_op); 
    }

    bool try_acquire(size_t idx) {
        uint64_t rel_off = idx * remotes.size();
        volatile uint64_t* rel_arr = (uint64_t*) remotes[my_id].releases->get_vaddr();
        rel_arr += rel_off;

        uint64_t max_ticket = 0;
        for (size_t i = 0; i < remotes.size(); ++i) {
            uint64_t rel_ticket = rel_arr[i];
            assert(rel_ticket < my_tickets[idx]);
            if (rel_ticket > max_ticket) max_ticket = rel_ticket;
        }

        return (max_ticket == (my_tickets[idx]-1));
    }

protected:
    void on_connect(uint32_t node_id, const std::vector<memory_region*>& conn_mrs,
            std::string_view arg) override
    {
        assert(conn_mrs.size() == 2);
        remote_info_lock.lock();
        assert(!remotes[node_id].tickets && !remotes[node_id].releases);
        remotes[node_id].id = node_id;
        remotes[node_id].tickets = conn_mrs[0];
        remotes[node_id].releases = conn_mrs[1];
        remote_info_lock.unlock();
    }

public:
    array_lock(channel* parent, std::string name, size_t num_locks,
            size_t num_hosts, size_t num_thr, manager& cm) :
        channel(parent, name, cm, expect_num(num_hosts-1)),
        remotes(num_hosts),
        holder_locks(num_locks), stat_locks(num_locks),
        req_counts(num_locks), my_tickets(num_locks)
    {
        size_t num_local_tickets = num_locks / num_hosts;
        if (my_id < num_locks % num_hosts) ++num_local_tickets;

        remotes[my_id].id = my_id;
#ifdef LOCO_DEVMEM
        remotes[my_id].tickets = mgr().mr_alloc(name + ".tickets", 
                memory_region::MR_FLAG_DEVMEM,
                num_local_tickets * sizeof(uint64_t));
        
        // all tickets start at 1, since released is initially 0
        mgr().fill_devmem(remotes[my_id].tickets, 1);
#else
        remotes[my_id].tickets = mgr().mr_alloc(name + ".tickets",
                0, num_local_tickets*sizeof(uint64_t));
        uint64_t* ticket_base =
            (uint64_t*) remotes[my_id].tickets->get_vaddr();
        for (size_t i = 0; i < num_local_tickets; ++i) {
            ticket_base[i] = 1;
        }
#endif

        remotes[my_id].tickets->enable_loopback(mgr());
        remotes[my_id].releases = mgr().mr_alloc(name + ".releases", 0,
                num_locks * num_hosts * sizeof(uint64_t));
        
        channel::request_remote_mr(name + ".tickets", 
#ifdef LOCO_DEVMEM
                memory_region::MR_FLAG_DEVMEM);
#else
                0);
#endif
        channel::request_remote_mr(name + ".releases", 0);
        channel::join();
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
        uint64_t local_waiters = req_counts[idx]++;
        DPRINTF("array_lock: decoupled request for lock %lu, with %lu other waiters",
                    idx, local_waiters);
        if (local_waiters == 0) {
            lock_req lr = request(idx);
            stat_locks[idx].unlock();
            return lr;
        } else {
            stat_locks[idx].unlock();
            return lock_req(idx);
        }
    }

    bool lock_complete(lock_req& lr) {
        if (lr.net_requestor) {
            if (lr.ack) {
                if (!lr.ack->is_done()) {
                    return false;
                } else {
                    mem_ref<uint64_t> result = 
                        lr.req_op.get_owned_ref<uint64_t>(mgr(), 0);
                    //my_tickets[lr.idx] = ATOMIC_HOSTORDER(result.get());
                    my_tickets[lr.idx] = result.get();
                    assert(my_tickets[lr.idx] > 0);
                    DPRINTF("array_lock: Completed req ack %p for idx %lu, got ticket %lu",
                        lr.ack, lr.idx, my_tickets[lr.idx]);
                    delete lr.ack;
                    lr.ack = NULL;
                }
            }
            return try_acquire(lr.idx);
        } else {
            assert(!lr.ack);
            return holder_locks[lr.idx].try_lock();
        }
    }

    template <class WaitFuncType>
    void lock (size_t idx, WaitFuncType wait_func) {
        if (idx >= stat_locks.size()) {
            throw std::runtime_error("Lock index out of range!");
        }
        stat_locks[idx].lock();
        uint64_t local_waiters = req_counts[idx]++;
        if (local_waiters == 0) {
            lock_req lr = request(idx);
            stat_locks[idx].unlock();
            while (!lock_complete(lr)) {
                wait_func();
            }
            DPRINTF("array_lock: acquired lock %lu with ticket %lu", idx, my_tickets[idx]);
        } else {
            DPRINTF("array_lock: requested lock %lu, with %lu other waiters",
                        idx, local_waiters);
            stat_locks[idx].unlock();
            while (!holder_locks[idx].try_lock()) {
                wait_func();
            }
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
        uint64_t local_waiters = req_counts[idx]--;
        if (local_waiters == 1) {
            rdma_op rel_op = ticket_rel_op(idx);
            ack_key* ack = new ack_key(mgr());
            (*ack) += mgr().post_rdma(rel_op);
            add_op_ack(rel_op, ack);

            // write the released value into our local array
            uint64_t r_idx = (idx * remotes.size()) + my_id;
            uint64_t* local_rel_base = (uint64_t*) remotes[my_id].releases->get_vaddr();
            local_rel_base[r_idx] = my_tickets[idx];
            DPRINTF("array_lock: released lock %lu to the network (ticket %lu)",
                    idx, my_tickets[idx]);
        } else {
            DPRINTF("array_lock: released lock %lu locally, %lu other waiters",
                    idx, local_waiters);
        }
        holder_locks[idx].unlock();
        stat_locks[idx].unlock();
    }

};

} // namespace loco
