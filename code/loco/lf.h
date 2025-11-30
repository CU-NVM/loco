/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#ifndef _LOCO_LF_H_
#define _LOCO_LF_H_

#include <iostream>
#include <map>
#include <queue>
#include <shared_mutex>
#include <rdma/rdma_cma.h>
#include <infiniband/verbs.h>
#include <thread>
#include <atomic>
#include <unistd.h>
#include <sys/mman.h>
#include <linux/mman.h>
#include <unordered_set>
#include <variant>
#include <optional>
#include <set>

#include "timeops.h"
#include "msg.h"
#include "poll_utils.h"

namespace loco {

extern const char* LOCO_PORT_NUMBER;
#define LOCO_DEVMEM

/* The lf_device object serializes access to the domain and
 * fabric FIDs, and allocates memory for channel MRs. */
// TODO: not a great abstraction, too many friends
class lf_device {
    // peer constructor uses these pointers directly
    friend class lf_peer;
    friend class lf_msgpool;
    friend class lf_events;
    friend class lf_network;
    ibv_context* dev = NULL;
    ibv_pd* pd = NULL;
    ibv_device_attr devattr;
    ibv_device_attr_ex devattr_ex;
    mutable std::mutex* _lock = NULL;

    // Normal memory allocation
    uintptr_t mr_map_base = 0;
    size_t mr_map_len = 0;
    std::vector<ibv_mr*> chunk_mrs;
    uintptr_t mr_alloc_head = 0;

    // Device memory allocation
#ifdef LOCO_DEVMEM
    ibv_dm* dm;
    ibv_mr* dm_mr;
    uint64_t dm_alloc_head = 0;
#endif
    
    // maximum amount of allocatable MR memory
    // our deployment script creates 16 1GB pages, and the message pool uses one
    static constexpr size_t MR_ALLOC_MAX_CHUNKS = 15;
    // minimum amount to map on demand
    // note that the use of MAP_HUGE_1GB below requires that this be a multiple of 1GB
    static constexpr size_t MR_ALLOC_CHUNK = 0x40000000; // 1 GB
    static constexpr size_t MR_ALLOC_GUARD_SIZE = MR_ALLOC_CHUNK * MR_ALLOC_MAX_CHUNKS;

    static constexpr int IBV_MR_ACCESS =
        (IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE |
            IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_ATOMIC);
    static constexpr int IBV_DM_MR_ACCESS = (IBV_MR_ACCESS | IBV_ACCESS_ZERO_BASED);

    static constexpr int GUARD_MAP_FLAGS = 
        (MAP_PRIVATE | MAP_ANON);
    static constexpr int ALLOC_MAP_FLAGS =
        (MAP_FIXED | MAP_ANON | MAP_PRIVATE | MAP_HUGETLB | MAP_HUGE_1GB);

    ibv_mr* addr_to_mr (uintptr_t addr) {
        uintptr_t off = addr - mr_map_base;
            size_t idx = off / MR_ALLOC_CHUNK;
        return chunk_mrs[idx];
    }

    void extend_mr_mapping(uintptr_t len) {
        if (len > MR_ALLOC_CHUNK) {
            throw std::runtime_error("Cannot create an MR larger than an alloc chunk");
        }
        uintptr_t curr_end = mr_map_base + mr_map_len;
        mr_alloc_head = curr_end; // this prevents an allocation from crossing multiple MRs
        uintptr_t new_end = mr_alloc_head + len;
        assert(new_end > curr_end && !(curr_end % MR_ALLOC_CHUNK));
        if (new_end > mr_map_base + MR_ALLOC_GUARD_SIZE) {
            throw std::runtime_error("MR memory reservation exhausted");
        }
        // align up to chunk size
        size_t aln = new_end % MR_ALLOC_CHUNK;
        if (aln) new_end += (MR_ALLOC_CHUNK - aln);

        // map
        size_t map_len = new_end - curr_end;
        assert(!(map_len % MR_ALLOC_CHUNK));
        void* map = mmap((void*) curr_end, map_len, PROT_READ | PROT_WRITE,
            ALLOC_MAP_FLAGS, -1, 0);
        if (map != (void*) curr_end) {
            throw sys_error(errno, "Failed to extend MR allocation");
        }
        mr_map_len += map_len;
        
        // bind MR
        ibv_mr* mr = ibv_reg_mr(pd, map, map_len, IBV_MR_ACCESS);
        if (!mr) {
            throw sys_error(errno, "Failed to register new chunk");
        }
        chunk_mrs.push_back(mr);
        assert(chunk_mrs.size() == (mr_map_len / MR_ALLOC_CHUNK));
    } 

    public:
#ifdef LOCO_DEVMEM
    ibv_dm* get_dm_ptr() {
        return dm;
    }
#endif

    lf_device() = default;

    lf_device (const char* name) {
        _lock = new std::mutex;
        ibv_context** devlist = rdma_get_devices(NULL);
        if (!devlist) {
            throw sys_error(errno, "Failed to get RDMA devices");
        }

        dev = NULL;
        for (size_t i = 0; devlist[i] != NULL; ++i) {
            const char* devname = ibv_get_device_name(devlist[i]->device);
            if (!strcmp(name, devname)) {
                dev = devlist[i];
                break;
            }
        }
        if (!dev) {
            throw std::runtime_error("Could not find requested device!");
        }

        int s = ibv_query_device(dev, &devattr);
        if (s != 0) {
            throw sys_error(s, "Could not get device attributes");
        }

        s = ibv_query_device_ex(dev, NULL, &devattr_ex);
        if (s != 0) {
            throw sys_error(s, "Could not get extended device attributes");
        }

        pd = ibv_alloc_pd(dev);
        if (!pd) {
            throw sys_error(errno, "Failed to allocate protection domain");
        }

#ifdef LOCO_DEVMEM
        /* Create an MR covering all available device memory. */
        ibv_alloc_dm_attr dm_alloc_attr = {
            .length = devattr_ex.max_dm_size,
            .log_align_req = 6, // align to cache line
            .comp_mask = 0
        };
        dm = ibv_alloc_dm(dev, &dm_alloc_attr);
        if (!dm) {
            throw sys_error(errno, "Failed to allocate device memory");
        }

        dm_mr = ibv_reg_dm_mr(pd, dm, 0, devattr_ex.max_dm_size, IBV_DM_MR_ACCESS);
        if (!dm_mr) {
            throw sys_error(errno, "Failed to create MR for device memory");
        }
        // TODO: zero the whole DM here
#endif
 
        /* Create a guard mapping aligned to the chunk size,
         * by overallocating and then trimming. */
        void* map = mmap(NULL, MR_ALLOC_GUARD_SIZE + MR_ALLOC_CHUNK,
            PROT_NONE, GUARD_MAP_FLAGS, -1, 0);
        if (map == MAP_FAILED) {
            throw sys_error(errno, "Failed to map guard page");
        }
        uintptr_t base = (uintptr_t) map;
        size_t aln = base % MR_ALLOC_CHUNK;
        size_t unmap_front = (aln) ? (MR_ALLOC_CHUNK - aln) : 0;
        size_t unmap_back = MR_ALLOC_CHUNK - unmap_front;
        uintptr_t aligned_base = base + unmap_front;
        assert(!(aligned_base % MR_ALLOC_CHUNK));
        assert((base + MR_ALLOC_GUARD_SIZE + MR_ALLOC_CHUNK - unmap_back)
            == (aligned_base + MR_ALLOC_GUARD_SIZE));
        if (unmap_front) {
            s = munmap((void*) base, unmap_front);
            if (s != 0) {
                throw sys_error(errno, "Failed to trim front of guard page");
            }
        }
        if (unmap_back) {
            s = munmap((void*) (aligned_base + MR_ALLOC_GUARD_SIZE), unmap_back);
            if (s != 0) {
                throw sys_error(errno, "Failed to trim back of guard page");
            }
        }
        mr_alloc_head = mr_map_base = aligned_base;
    }

    void* alloc_mrmem(size_t len, size_t aln, uint32_t& lkey, uint32_t& rkey) {
        _lock->lock();
        assert(len >= aln);
        assert(mr_alloc_head);
        // align
        uintptr_t head_aln = mr_alloc_head % aln;
        if (head_aln) mr_alloc_head += (aln - head_aln);       
        
        if (mr_alloc_head + len > mr_map_base + mr_map_len) {
            extend_mr_mapping(len);
        }
        
        ibv_mr* mr = addr_to_mr(mr_alloc_head);
        lkey = mr->lkey;
        rkey = mr->rkey;

        void* mem = (void*) mr_alloc_head;
        mr_alloc_head += len;

        _lock->unlock();
        return mem;
    }

#ifdef LOCO_DEVMEM
    uint64_t alloc_devmem(size_t len, size_t aln, uint32_t& lkey, uint32_t& rkey) {
        _lock->lock();
        assert(len >= aln);
        uint64_t aln_up = dm_alloc_head % aln;
        if (aln_up) dm_alloc_head += (aln - aln_up);

        size_t off = dm_alloc_head;
        dm_alloc_head += len;
        if (dm_alloc_head > devattr_ex.max_dm_size) {
            throw std::runtime_error("Device memory exhausted!");
        }

        lkey = dm_mr->lkey;
        rkey = dm_mr->rkey;
        _lock->unlock();
        return off;
    }

    size_t devmem_available() const {
        return devattr_ex.max_dm_size - dm_alloc_head;
    }
#endif

    void release () {
        for (ibv_mr* mr : chunk_mrs) {
            ssize_t s = ibv_dereg_mr(mr);
            if (s != 0) {
                throw sys_error(s, "Error closing chunk MR");
            }
        }
        int s;
#ifdef LOCO_DEVMEM
        s = ibv_dereg_mr(dm_mr);
        if (s != 0) {
            throw sys_error(s, "Error closing device memory MR");
        }
        s = ibv_free_dm(dm);
        if (s != 0) {
            throw sys_error(s, "Error freeing device memory");
        }
#endif
        s = ibv_dealloc_pd(pd);
        if (s != 0) {
            throw sys_error(s, "Error closing protection domain");
        }
        s = ibv_close_device(dev);
        if (s != 0) {
            throw sys_error(s, "Error closing RDMA device");
        }
        s = munmap((void*) mr_map_base, MR_ALLOC_GUARD_SIZE);
        if (s != 0) {
            throw sys_error(errno, "Error unmapping MR mem");
        }
    }

    const ibv_device_attr& attr() const {
        return devattr;
    }

    const ibv_device_attr_ex& attr_ex() const {
        return devattr_ex;
    }
};

void manager_drain_peer(void*, void*);
class lf_network;
class lf_events;

class lf_peer {
    friend lf_network;
    friend lf_msg;

    lf_network& net;

    struct alignas(64) thr_ep_info {
        rdma_cm_id* ep;
        std::atomic<bool> unfenced;

        thr_ep_info (rdma_cm_id* e) : ep(e), unfenced(false) {}
    };
    
    // this lock protects the core state and the ep set
    mutable std::shared_mutex ep_lock;
    rdma_cm_id* msg_ep = NULL;
    // eps that have been bound to a thread
    std::unordered_map<pthread_t, thr_ep_info*> thr_eps;
    // incoming eps that have not yet been fully set up
    std::set<rdma_cm_id*> inprog_eps;
    // incoming eps that have been fully set up but not bound to a thread
    std::vector<rdma_cm_id*> unbound_eps;
    size_t nqp_rank = 1;
    // metadata for the MR targeted by zlr fence operations.
    // the fence has the same behavior for any valid MR.
    std::optional<std::pair<uint64_t, uint32_t>> fence_mr;

    rdma_addrinfo* peer_addr = NULL;
    // fill rx buffers up to this amount
    static constexpr size_t MAX_RX_POST = 512;
    // do not post an rx buffer batch smaller than this
    static constexpr size_t MIN_RX_POST = 8;
    // buffer count at which threads try to refill the rx buffers
    static constexpr size_t RX_POST_REFILL = MAX_RX_POST / 2;
    // retry messages this many times if a recv buffer is not available
    static constexpr uint8_t MAX_MSG_RETRY = 1;
    std::atomic<unsigned> rx_posted = 0;
    int rx_expected_flush = 0;
    
    // this lock protects the message queue
    // if acquiring together with ep_lock, take ep_lock first
    std::mutex mq_lock;
    std::queue<iovec> msg_queue; 
    static constexpr auto EP_COND_TMO = 
        std::chrono::microseconds(20);

#ifdef LOCO_DUPLICATE_WRID_CHECK
    std::unordered_set<uint64_t> dup_checker;
    static constexpr size_t DUP_CHECKER_WIDTH = 1024;
#endif
 
    uint32_t node_id;
public:
    enum endpoint_state {STATE_DOWN, STATE_INITIATED, STATE_ACCEPTED,
        STATE_READY, STATE_FAILED, STATE_SHUTDOWN};
private:
    endpoint_state state = STATE_DOWN;

    void rxbuf_fill (lf_msgpool& msg_pool);

    void _rdmacm_close_endpoint(rdma_cm_id* ep);
    void _epi_close_endpoint(thr_ep_info* epi);
    bool _close_endpoint(rdma_cm_id* ep);

    thr_ep_info* create_thr_epi();

protected:
    void bye() {
        ep_lock.lock();
        state = STATE_SHUTDOWN;
        ep_lock.unlock();
    }

    bool close_endpoint(rdma_cm_id* ep) {
        ep_lock.lock();
        bool empty = _close_endpoint(ep);
        ep_lock.unlock();
        return empty;
    }

    void close_all_endpoints();

    void add_subconn(rdma_cm_event* event); 
    bool contains(rdma_cm_id* ep);
       
    // time to wait before reconnecting to a not-found peer
    static constexpr timespec RECONN_WAIT_TIME = {1, 0}; // 1 s
    // time to wait before resending when the queue is full
    static constexpr timespec RESEND_WAIT_TIME = {0, 100000000}; // 100 ms

    bool _try_post (const void* buf, size_t len, uint32_t lkey, lf_msgpool& msg_pool) {
        assert(len <= UINT_MAX);
        ibv_sge msge = {
            .addr = (uint64_t) buf,
            .length = (uint32_t) len,
            .lkey = (uint32_t) lkey
        };

        ibv_send_wr mwr;
        mwr.wr_id = (uint64_t) buf;
        mwr.next = NULL;
        mwr.sg_list = &msge;
        mwr.num_sge = 1;
        mwr.opcode = IBV_WR_SEND;
        mwr.send_flags = IBV_SEND_SIGNALED;
        mwr.imm_data = 0;

        ibv_send_wr* bad_wr = NULL;

        int s = ibv_post_send(msg_ep->qp, &mwr, &bad_wr); 
        if (s == ENOMEM) { // pipe full
            return false;
        } else if (s != 0) {
            throw sys_error(s, "Failed to send message");
        }
#ifdef LOCO_DEBUG
        msg_sent.fetch_add(1);
        DPRINTF("peer: sent msg buf %p to node %u", buf, node_id);
#endif
        return true;
    }

public: 
    // Notify the endpoint that a message consumed a posted recv buf
    void rx_notify (lf_msgpool& msg_pool) {
#ifdef LOCO_DEBUG
        msg_recv.fetch_add(1);
#endif
        unsigned rxp = rx_posted.fetch_sub(1);
        assert(rxp > 0 && rxp <= MAX_RX_POST);
        if (rxp <= RX_POST_REFILL) {
            rxbuf_fill(msg_pool);
        }
    }

    lf_peer(uint32_t id, rdma_cm_id* cm_id, lf_network& n,
            rdma_cm_event* event, lf_msgpool* msg_pool); 

    lf_peer(uint32_t id, lf_network& n, const std::string& hostname,
            rdma_addrinfo* hints, lf_msgpool* msg_pool); 

    void accept_conn(rdma_cm_event*, lf_msgpool*);

    bool establish_conn(rdma_cm_id* ep) {
        ep_lock.lock();
        bool is_primary = (ep == msg_ep);
        if (is_primary) {
            assert(state == STATE_ACCEPTED || state == STATE_INITIATED);
            state = STATE_READY;
            mq_lock.lock();
            if (rx_expected_flush < 0) {
                throw std::runtime_error("Unexpected rx buffer flush");
            }
            mq_lock.unlock();
            DPRINTF("network: established primary connection %p with peer %u", 
                ep, node_id);
        } else { 
            auto f_it = inprog_eps.find(ep);
            if (f_it == inprog_eps.end()) {
                throw std::runtime_error("Establish event for unknown secondary conn");
            }
            DPRINTF("network: established secondary connection %p with peer %u",
                ep, node_id);
            unbound_eps.push_back(ep);
            inprog_eps.erase(f_it);
        }
        ep_lock.unlock();
        return is_primary;
    }

    static uint64_t encode_bufpeer (lf_peer* remote, size_t buf_idx) {
        assert(buf_idx <= UINT_MAX);
        return (uint64_t) ((buf_idx << 32) | (uint64_t) remote->node_id);
    }

    static uint32_t decode_bufpeer(uint64_t bp, size_t& buf_idx) {
        buf_idx = bp >> 32;
        return (uint32_t) (bp & UINT_MAX);
    }

    void try_connect ();
    timespec defer_reconn (lf_msgpool* msg_pool); 

    // the "top half" work done immediately after a connection fails.
    // the more heavyweight closing and reopening of the endpoint is 
    // pushed on the work queue as manager_defer_reconn.
    void fail_notify () {
        ep_lock.lock();
        mq_lock.lock();
        assert(state == STATE_INITIATED);
        state = STATE_FAILED;
        rx_expected_flush += rx_posted.load(std::memory_order_acquire);
        rx_posted.store(0, std::memory_order_release);
        mq_lock.unlock();
        ep_lock.unlock();
        DPRINTF("network: connection attempt to peer %u failed", node_id);
    }

#ifdef LOCO_DEBUG
    std::atomic<uint64_t> msg_sent;
    std::atomic<uint64_t> msg_recv;
#endif

    void drain_msg_queue (lf_msgpool* mp); 

    // try to set the target fence MR data. no-op if it is already set.
    void try_set_fence_mr(uint64_t, uint32_t);
    // send a ZLR on all thread eps with outstanding unfenced operations.
    // split into two halves for performance reasons (see manager::fence)
    size_t fence_all_th();
    void fence_all_bh(wrid_set::iterator_impl&);

    void rx_flush_notify () {
        ep_lock.lock();
        mq_lock.lock();
        if (rx_expected_flush <= 0 
                && state != STATE_INITIATED && state != STATE_FAILED) {
            throw std::runtime_error("Rx buffer flushed unexpectedly!");
        } else {
            --rx_expected_flush;
        }
        ep_lock.unlock();
        mq_lock.unlock();
    }

    // Post a buffer to be sent to this peer
    void post_msg (const void* buf, size_t len, lf_msgpool* mp);
    // Post an RDMA operation on this peer
    void post_rdma(ibv_send_wr* wr, bool unfenced); 

    uint32_t get_id () const {
        return node_id;
    }   

    endpoint_state get_state () const {
        ep_lock.lock_shared();
        endpoint_state ret = state;
        ep_lock.unlock_shared();
        return ret;
    }

    lf_peer(lf_peer&) = delete;
    lf_peer(lf_peer&&) = delete;

}; 

/* Asynchronous event management */
class lf_events { 
public:
    // index == 0: nothing dequeued
    // index == 1: eq event dequeued
    // index == 2: comps dequeued, variant contains the count
    using dq_type = std::variant<bool, void*, size_t>;

    /* Maximum size of the various event notifiers that
     * can be written out by dequeue_next. */
    static constexpr size_t MAX_EVENTBUF =
        std::max({128ul, sizeof(rdma_cm_event), sizeof(ibv_wc)});

    static constexpr size_t MAX_POLL_BATCH = 1024;

    typedef void (*work_func_t)(void *, void *);
private:

    // You would think these could just match the attributes
    // reported by ibv_query_device, but no. That is not at all the case.
    // they must be determined by pure trial and error.
    static constexpr ibv_qp_cap DEFAULT_QP_CAP = {
        .max_send_wr = 1024,
        .max_recv_wr = 1024,
        .max_send_sge = 4,
        .max_recv_sge = 1, // we do not use vectored io for recvs
        .max_inline_data = 0 // we do not use inline data
    }; 

    ibv_cq* c_queue = NULL;
    rdma_event_channel* e_queue = NULL;
    ibv_qp_init_attr init_attrs;
    std::mutex event_lock;

    std::string cq_error_str(ibv_wc* err);
    std::string eq_error_str(rdma_cm_event* err);
    
    struct alignas(64) eventbuf {
        char buf[MAX_EVENTBUF];

        operator void* () {
            return (void*) buf;
        }
    };

    /* Pool of buffers to hold event data */
    static constexpr size_t EBUF_PER_PEER = 2048;
    static constexpr size_t Q_BUFCNT = EBUF_PER_PEER * LOCO_NODE_ALLOC;
    std::mutex ebuf_lock;
    std::array<eventbuf, Q_BUFCNT> ebuf_pool;
    uset<size_t, Q_BUFCNT> free_ebufs;
    
    struct alignas(64) work_item {
        work_func_t work_func;
        void* work_arg;
    };

    /* Queue of work items delegated to worker threads*/
    std::mutex work_lock;
    std::condition_variable work_cv;
    bool worker_exit = false;
    static constexpr size_t WORKS_PER_PEER = 2048;
    static constexpr size_t WORK_Q_SIZE = WORKS_PER_PEER * LOCO_NODE_ALLOC;
    std::array<work_item, WORK_Q_SIZE> work_q;
    // push at tail, pop at head
    size_t work_tail = 0;
    size_t work_head = 0;
    bool work_full = false;
    void _push_work (work_func_t wfunc, void* arg);

    struct alignas(64) timed_work_item {
        work_item w;
        timespec t;
        timed_work_item* next = NULL;
    };

    /* Linked list of work to be done in the future */
    // The timed_lock must always be acquired AFTER the work_lock,
    // if both are held at the same time.
    std::mutex timed_lock;
    static constexpr size_t DEFERS_PER_PEER = 16;
    static constexpr size_t TIMED_Q_SIZE = DEFERS_PER_PEER * LOCO_NODE_ALLOC;
    std::array<timed_work_item, TIMED_Q_SIZE> timed_pool;
    uset<size_t, TIMED_Q_SIZE> timed_free;
    timed_work_item* timed_tail = NULL;


public:
    bool pop_work (void* object);
    void push_work_items (work_func_t* wfuncs, void** args, size_t count);
    void defer_work(work_func_t wfunc, void* arg, timespec when);
    void try_deferred_work(); 

    size_t dequeue_comps(ibv_wc**);
    rdma_cm_event* dequeue_event();

    void* get_ebuf () {
        ebuf_lock.lock();
        auto it = free_ebufs.begin();
        if (it == free_ebufs.end()) {
            throw std::runtime_error("Event buffer pool exhausted!");
        }
        size_t buf_idx = *it;
        free_ebufs.remove(buf_idx);
        void* ebuf = (void*) &ebuf_pool[buf_idx];
        memset(ebuf, 0, sizeof(eventbuf));

        ebuf_lock.unlock();
        return ebuf;
    }

    void put_ebuf (void* ebuf) {
        ebuf_lock.lock();
        size_t buf_idx = (((char*) ebuf) - (char*) ebuf_pool.data()) / sizeof(eventbuf);
        free_ebufs.insert(buf_idx);
        ebuf_lock.unlock();
    }

    void push_work (work_func_t wfunc, void* arg) {
        work_lock.lock();
        _push_work(wfunc, arg);
        work_lock.unlock();
        work_cv.notify_one();
    }
    
    // TODO: integrate dq exit into this function
    void notify_exit () {
        work_lock.lock();
        worker_exit = true;
        work_lock.unlock();
        work_cv.notify_all();
    }

    const ibv_qp_init_attr* init_attr() {
        return &init_attrs;
    }

    void ack_event(rdma_cm_event* event) {
        event_lock.lock();
        int s = rdma_ack_cm_event(event);
        if (s != 0) {
            throw sys_error(errno, "Failed to ack CM event");
        }
        event_lock.unlock();
    }

    void bind_ep (rdma_cm_id* ep) {
        event_lock.lock();
        int s = rdma_migrate_id(ep, e_queue);
        if (s != 0) {
            throw sys_error(errno, "Failed to bind to eq");
        }
        event_lock.unlock();
    }

    lf_events(lf_device& dev); 
    ~lf_events() noexcept(false) {
        int s = ibv_destroy_cq(c_queue);
        if (s != 0) {
            throw sys_error(s, "Failed to close cq");
        }
        rdma_destroy_event_channel(e_queue);
    }

    lf_events(lf_events&) = delete;
    lf_events(lf_events&&) = delete;
};

// This class manages connections to peers
class lf_network {
    std::map<uint32_t, lf_peer*> peers;
    // we need to maintain both endpoints for loopback communication.
    // Since we only do one-sided RDMA on loopback, the rx (accepted) 
    // endpoints are only used for network setup and teardown
    lf_peer* local_rx;

    node_set peer_set;
    rdma_cm_id* passive_endpoint = NULL;
    mutable std::mutex lock;
    std::condition_variable exit_cv;
    static constexpr int RDMA_LISTEN_PERNODE = 32;

    lf_device& dev;
    lf_events& events;
    uint32_t local_id;
    // we store the ID of the thread that constructs the manager,
    // which is always the thread which maps to the msg_ep in each peer
    pthread_t cons_thr;

    decltype(peers)::iterator _endpoint_to_peer(rdma_cm_id* ep);

public:
    static constexpr timespec PEER_CLOSE_WAIT = {0, 500000000}; // 500 ms
    void handle_connreq (rdma_cm_event* event, lf_msgpool* msg_pool); 
    lf_peer* handle_established(rdma_cm_event* event);

    void handle_shutdown (rdma_cm_id* ep);
    void recv_bye (uint32_t node_id);

    lf_device& get_device() { return dev; }
    lf_events& get_events() { return events; }
    uint32_t get_local_id() { return local_id; }
    pthread_t get_cons_thr() { return cons_thr; }

    // The set of peers who we have initiated a connection to or recieved a connreq from
    node_set get_known_peers () const {
        lock.lock();
        node_set ret = peer_set;
        lock.unlock();
        return ret;
    }

    lf_peer* get_peer(uint32_t id) const {
        lf_peer* ret = NULL;
        lock.lock();
        if (!peer_set.contains(id)) {
            lock.unlock();
            return NULL;
        }

        auto it = peers.find(id);
        if (it != peers.end()) ret = it->second;
        lock.unlock();
        return ret;
    }
    
    lf_peer* peer_from_ep(rdma_cm_id* ep) {
        lock.lock();
        auto it = _endpoint_to_peer(ep);
        if (it == peers.end()) {
            throw std::runtime_error("Could not find peer!");
        }
        lf_peer* ret = it->second;
        lock.unlock();
        return ret;
    }

    size_t fence_all_th(node_set&);
    void fence_all_bh(node_set, wrid_set&);

    void disconnect (lf_msgpool* msg_pool);

    void init(lf_msgpool* msg_pool,
            const std::map<uint32_t, std::string>& hosts); 

    lf_network(lf_device& d, lf_events& e, uint32_t l_id) 
        : dev(d), events(e), local_id(l_id), cons_thr(pthread_self()) {}
    lf_network(lf_network&) = delete;
    lf_network(lf_network&&) = delete;
};

} // namespace LOCO

#endif  // _LOCO_LF_H_
