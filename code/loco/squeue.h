/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "loco.h"

namespace loco {

template <class T>
class squeue : public channel {
    using hashval = util::hashval<T>;
    const uint64_t queue_size;
    
    atomic_var head; // write to head
    atomic_var tail; // read from tail
    mem_ref_deleter del_mgr;

    // our memory region is at the appropriate index in bufs
    std::vector<memory_region*> bufs;
    volatile hashval* local_buf;

    void access_slot(ibv_wr_opcode op,
        mem_ref<hashval>& lmem, uint64_t seq_num,
        ack_key* ack) 
    {
        assert(op == IBV_WR_RDMA_READ || op == IBV_WR_RDMA_WRITE);
        bool fence = (op == IBV_WR_RDMA_WRITE);
        bool delegate_free = !ack;
        if (delegate_free) {
            ack = new ack_key(mgr());
            assert(!lmem.is_shared());
        } else {
            ack->reset();
            assert(lmem.is_shared()); 
        }
        
        uint64_t q_idx = seq_num % queue_size;
        uint64_t r = q_idx % bufs.size();
        uint64_t r_idx = q_idx / bufs.size();
        DPRINTF("squeue: decoded seq_num %lu: q_idx=%lu r=%lu r_idx=%lu",
            seq_num, q_idx, r, r_idx);

        if (r != my_id) { // remote access
            rdma_op the_op;
            the_op.add_local(&lmem);

            uint64_t r_off = r_idx * sizeof(hashval);
            the_op.add_remote(bufs[r], r_off);
            the_op.set_opcode(op);
            (*ack) += mgr().post_rdma(the_op, fence);
            if (delegate_free) {
                del_mgr.add_op_ack(mgr(), the_op, ack);
            }
        } else { // local access
            // note that if the caller wanted to delegate freeing the mem ref,
            // its ownership is never transferred for local accesses and it
            // is freed when it goes out of scope in the caller
            if (op == IBV_WR_RDMA_READ) {
                lmem.set(local_buf[r_idx]);
            } else {
                local_buf[r_idx] = lmem.get();
            }
        }
    }

    protected:
    void on_connect (uint32_t node_id,
        const std::vector<memory_region*>& conn_mrs, std::string_view arg) override
    {
        assert(arg.empty() && node_id < bufs.size());
        assert(conn_mrs.size() == 1);
        bufs[node_id] = conn_mrs.front();
        assert(bufs[node_id]->get_size() == bufs[my_id]->get_size());
    }

    public:
    void push(const T* val) {
        // overlap incrementing the head and reading the tail
        wrid_set wrids;
        wrids |= tail.post_load_host();
        wrids |= head.post_fetch_add(1);
        ack_key ack(mgr());
        ack += wrids;
        ack.wait();

        uint64_t seq_num = head.load_result();
        uint64_t oldest = tail.load_local();
        DPRINTF("PUSH got: head=%lu tail=%lu", seq_num, oldest);
        // wait until the tail has advanced past our slot on the previous lap
        // (e.g. someone has started reading our slot)
        while (seq_num >= queue_size && oldest <= (seq_num - queue_size)) {
            oldest = tail.load();
            DPRINTF("squeue: PUSH spinning on tail: current=%lu needed=%lu",
                oldest, (seq_num - queue_size));
        }

        // now, spin until the slot becomes invalid (reader is done with it)
        mem_ref<hashval> mem(mgr());
        mem.set_shared();
        do {
            access_slot(IBV_WR_RDMA_READ, mem, seq_num, &ack);
            ack.wait();
            DPRINTF("PUSH read slot %lu, status=%s",
                seq_num, ((mem.get().valid()) ? "valid" : "invalid"));
        } while (mem.get().valid());
 
        // finally, write our value to the slot
        mem.set(hashval(val));
        mem.clear_shared(); // delegate freeing this memory
        access_slot(IBV_WR_RDMA_WRITE, mem, seq_num, NULL);
    }

    T pop() {
        // overlap incrementing the tail and reading the head
        wrid_set wrids;
        wrids |= head.post_load_host();
        wrids |= tail.post_fetch_add(1);
        ack_key ack(mgr());
        ack += wrids;
        ack.wait();

        uint64_t seq_num = tail.load_result();
        uint64_t newest = head.load_local();
        DPRINTF("squeue: POP got tail=%lu head=%lu",
                seq_num, newest);
        // wait until the head has advanced past our slot
        // (e.g. someone has started writing out slot)
        while (newest <= seq_num) {
            newest = head.load();
            DPRINTF("squeue: PULL spinning on head: current=%lu needed=%lu",
                    newest, seq_num);
        }

        // read the slot, repeat until it is consistent (write is complete)
        mem_ref<hashval> dest(mgr());
        dest.set_shared();
        do {
            access_slot(IBV_WR_RDMA_READ, dest, seq_num, &ack);
            ack.wait();
            DPRINTF("squeue: POP read slot %lu, status=%s",
                seq_num, ((dest.get().valid()) ? "valid" : "invalid"));
        } while (!dest.get().valid());
        
        // save a copy of the result
        T ret = dest.get().value();
        
        // mark the slot invalid to indicate that we are done with it
        dest.get().unhash();
        dest.clear_shared(); // delegate freeing this memory
        access_slot(IBV_WR_RDMA_WRITE, dest, seq_num, NULL);

        return ret;
    }

    squeue(channel* parent, std::string name, manager& cm,
            size_t num_remote, size_t qsize) :
        channel(parent, name, cm, expect_num(num_remote-1)),
        queue_size(qsize),
        head(this, "head", 0, cm, 0, expect_inherit(this)),
        tail(this, "tail", num_remote-1, cm, 0, expect_inherit(this)),
        bufs(num_remote, NULL)
    {
        if (qsize % num_remote) {
            throw std::runtime_error(
                "Queue size must be evenly divisible by remote count");
        }
        assert(bufs.size() > my_id);

        size_t q_per_remote = qsize / num_remote;
        std::string mr_name = name + ".qbuf";
        bufs[my_id] = mgr().mr_alloc(mr_name, 0,
            q_per_remote*sizeof(hashval), alignof(hashval));
        assert(bufs[my_id]);
        channel::request_remote_mr(mr_name, 0);

        // mark all slots invalid to start with
        local_buf = (volatile hashval*) bufs[my_id]->get_vaddr();
        T v = {};
        volatile hashval hv(&v);
        for (size_t i = 0; i < q_per_remote; ++i) {
            local_buf[i] = hv;
            local_buf[i].unhash();
        }

        channel::join();
    }

    squeue(std::string name, manager& cm, size_t num_remote, size_t qsize) :
        squeue(NULL, name, cm, num_remote, qsize) {}

    ~squeue() {
        delete bufs[my_id];
    }
};

} // namespace loco
