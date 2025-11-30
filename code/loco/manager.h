/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#ifndef _LOCO_MANAGER_H_
#define _LOCO_MANAGER_H_

#include "lf.h"
#include "poll_utils.h"
#include "channels.h"

namespace loco {

/* The registry tracks local channels and MRs. */
class registry {

    std::map<std::string, channel*, std::less<>> chans;
    std::map<std::string, channel_request*, std::less<>> chan_reqs;
    // The set of peers which are eligible to join newly constructed local channels
    node_set joinable_peers;
    mutable std::mutex chan_lock;

    std::map<std::string, memory_region*, std::less<>> local_mrs;
    std::map<std::pair<uint32_t, std::string>, memory_region*, std::less<>> remote_mrs;
    mutable std::mutex mr_lock;

    std::condition_variable ready_cv;
    bool _all_ready();
    void _prune_requests();

    public:
    void recv_join(uint32_t node_id, const lf_msg& msg);
    void recv_connect(lf_peer* remote, const lf_msg& msg);
    void prep_connect(channel* chan, uint32_t node_id,
            const std::vector<mr_request>& join_mrs, lf_msg& msg,
            const std::string& arg);
    void prep_join(channel* chan, lf_peer* remote, lf_msg& msg,
            const std::string& arg);
    void peer_join_existing(lf_peer* remote, lf_msgpool* msg_pool, lf_events* events);
    void wait_for_ready();

    memory_region* new_local_mr (std::string_view name, uint32_t flags,
        size_t len, size_t aln, lf_device& dev)
    {
        memory_region* l_mr = new memory_region(dev, name, flags, len, aln);

        mr_lock.lock();
        auto emplit = local_mrs.emplace(name, l_mr);
        if (!emplit.second) {
            throw std::runtime_error("Creating duplicate local MR!");
        }
        mr_lock.unlock();

        return l_mr;
    }

    node_set chan_register(channel* chan);

    // the user is responsible for destroying the channels and MRs they create
    // the good (?) news is, libfabric will yell at you if you don't (with assertions enabled)
    // TODO: add method to properly deregister MRs
    ~registry () {}

};

class tempmem_pool;
class manager {
    
    // the lf fabric and domain, encapsulated with a lock
    lf_device dev;
    // The group of connected peers
    lf_network* peers;
    // Asynchronous event queues
    lf_events* events;
    // Pool of memory for message-passing
    lf_msgpool* msg_pool;
    // Channel and memory region registry
    registry* channels;
    // RMA completion manager
    PollingData* completions;
    
    static constexpr size_t WORKER_THREAD_COUNT = 3;
    static constexpr unsigned  DEFERRED_WORK_CHECK_FREQ = 64;
    std::atomic<bool> poll_exit = false;
    std::thread* cq_thread = NULL;
    std::thread* eq_thread = NULL;
    std::vector<std::thread> worker_threads;
    std::array<std::atomic<bool>, WORKER_THREAD_COUNT> worker_exit = {false};

    void cq_loop();
    void eq_loop();
    void work_loop();

    bool handle_eq_error(rdma_cm_event* err);
    bool handle_cq_error(ibv_wc* err);

    /* These are called from the primary polling thread. 
     * It passes all message recvs and eq events to worker threads for dispatch. */
    void handle_cq(ibv_wc* wc, size_t count);

    /* These are the methods called by the worker threads, via static wrappers. */
    void do_msg_work(void* buf);
    void do_eq_work(void* buf);
    void defer_reconn(lf_peer* peer);

    static void manager_do_msg_work(void* self, void* buf) {
        ((manager*) self)->do_msg_work(buf);
    }

    static void manager_do_eq_work(void* self, void* buf) {
        ((manager*) self)->do_eq_work(buf);
    }

    static void manager_peer_reconnect(void* self, void* peer) {
        manager* cm = (manager*) self;
        ((lf_peer*) peer)->try_connect();
    }

    static void manager_peer_shutdown(void* self, void* ep) {
        manager* cm = (manager*) self;
        cm->peers->handle_shutdown((rdma_cm_id*) ep);
    }

    // TODO: bad design, this is
    friend void manager_drain_peer(void*, void*);
    
    static void manager_defer_reconn (void* self, void* p) {
        manager* cm = (manager*) self;
        lf_peer* peer = (lf_peer*) p;
        cm->defer_reconn(peer);
    }

    bool wc_rma_opcode(ibv_wc_opcode opcode);
        
    void do_recv_work(ibv_wc* wc);
    void handle_established(rdma_cm_event* event);

    static thread_local tempmem_pool* temp_pool; 

    manager(const manager&) = delete;
    manager(manager&&) = delete;

protected:
    friend channel;
    friend void loco_cq_thread(manager* cm);
    friend void loco_eq_thread(manager* cm);
    friend void loco_worker_thread(manager* cm, unsigned idx);

    void chan_join (channel* chan);
    void chan_connect (uint32_t peer_id, channel* chan,
        const std::vector<mr_request>& join_mrs); 

public:
    const uint32_t my_id;

    node_set all_peers() const;
    manager(const std::map<uint32_t, std::string>& peers, uint32_t m_id);
    void wait_for_ready ();
    wrid_set post_rdma(const rdma_op& op, bool fenced = false); 
    // the point of this method is to allocate contiguous wrids,
    // it currently does not do any batching beyond this
    wrid_set post_rdma_multi(const rdma_op* ops, size_t num_ops);
    memory_region* mr_alloc (std::string_view name, uint32_t flags, 
        size_t len, size_t aln=64);
    void attach_wrids(ack_key& key, const wrid_set& wrids);

    void* get_tempmem(size_t, uint32_t&);
    void free_tempmem(void*, size_t);

    wrid_set fence(node_set nodes = node_set());

    lf_peer* local_peer () {
        lf_peer* ret = peers->get_peer(my_id);
        assert(ret);
        return ret;
    }

#ifdef LOCO_DEVMEM
    void fill_devmem (memory_region* mr, uint64_t v) {
        ibv_dm* dm = dev.get_dm_ptr();
        mr->fill_dm(dm, v);
    }

    size_t dm_avail() const {
        return dev.devmem_available();
    }
#endif

    ~manager() noexcept(false); 
};

} // namespace loco

#endif // _LOCO_MANAGER_H_

