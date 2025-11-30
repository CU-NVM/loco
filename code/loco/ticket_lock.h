/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "loco.h"

namespace loco {

class ticket_lock : public channel {
    atomic_var ticket;
    sst_var<uint64_t> released;
    uint64_t local_req = 0;
    std::optional<uint64_t> my_ticket = std::nullopt;
    // this lock protects the local req count
    spinlock lr_lock;
    // this lock is held from request() to unlock() by the holding local thread
    // it protects the sub-channels and the my_ticket member
    std::mutex holder_lock;

    void request () {
        holder_lock.lock();
        assert(!my_ticket);
        my_ticket = ticket.fetch_add(1);
        DPRINTF("REQUESTED ticket %zu", *my_ticket); 
        assert(*my_ticket > 0 && "1 should be the minimum ticket value!");
    } 

    bool try_acquire () {
        assert(my_ticket);
        uint64_t max_ticket = 0;
        //DPRINTF("Release scan (waiting for %zu):", my_ticket-1);
        for (auto it = released.cbegin(); it != released.cend(); ++it) {
            uint64_t v_ticket = it->second->load();
            if (v_ticket > max_ticket) max_ticket = v_ticket;
            //DPRINTF("\t%u\t%zu", it->first, v_ticket); 
        }
        //DPRINTF("Current max: %zu\n", max_ticket);
        bool ret = (max_ticket == *my_ticket-1);
        if (ret) {
            DPRINTF("ACQUIRED lock for ticket %zu\n", *my_ticket);
        }
        return ret;
    }
        
public:
    // note that the ticket has an initial value of 1,
    // since initially 'released' will be all zero
    ticket_lock(channel* parent, std::string name, uint32_t host, 
            manager& cm, expect_info exp) :
        channel(parent, name, cm, exp), ticket(this, host, cm, 1),
        released(this, "released", cm, expect_inherit(this)) 
    {
        channel::join();
    }

    ticket_lock(channel* parent, uint32_t host, manager& cm) :
        ticket_lock(parent, "lock", host, cm, expect_inherit(parent)) {}

    ticket_lock(std::string name, uint32_t host, manager& cm, expect_info exp) :
        ticket_lock(NULL, name, host, cm, exp) {}

    // TODO: figure out how to merge lock() methods
    template <class WaitFuncType>
    void lock (WaitFuncType wait_func) {
        // getting the local_waiter count must be atomic wrt acquiring
        // the block_lock
        lr_lock.lock();
        uint64_t local_waiters = local_req++;
        if (local_waiters == 0) {
            request();
            lr_lock.unlock();
            while (!try_acquire()) {
                wait_func();
            }
        } else {
            DPRINTF("REQUESTED lock, %lu other waiters", local_waiters);
            lr_lock.unlock();
            while (!holder_lock.try_lock()) {
                wait_func();
            }
        }
    }   

    void lock () {
        // getting the local_waiter count must be atomic wrt acquiring
        // the block_lock
        lr_lock.lock();
        uint64_t local_waiters = local_req++;
        if (local_waiters == 0) {
            request();
            lr_lock.unlock();
            while (!try_acquire());
        } else {
            DPRINTF("REQUESTED lock, %lu other waiters", local_waiters);
            lr_lock.unlock();
            holder_lock.lock();
        }
    }   
    
    void unlock() {
        assert(my_ticket);
        lr_lock.lock();
        uint64_t local_waiters = local_req--;
        if (local_waiters == 1) {
            // if another thread happens to increment local_req here,
            // it will immediately re-request the network lock
            // after we release local_lock
            released.store_mine(*my_ticket);
            // fence enforces order of the release write with respect to in-flight reads
            released.push_broadcast_fence();
            DPRINTF("RELEASED network lock for ticket %zu\n", *my_ticket);
            my_ticket = std::nullopt;
        } else {
            DPRINTF("RELEASED local lock for ticket %zu, %lu local waiters",
                    *my_ticket, local_waiters); 
        }
        holder_lock.unlock();
        lr_lock.unlock();
    }
};

} // namespace loco
