/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
/**
 * @file lf.cpp
 * Implementation of RDMA interface defined in lf.h.
 */
#include <arpa/inet.h>
#include <byteswap.h>
#include <errno.h>
#include <fcntl.h>
#include <iostream>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/mman.h>
#include <netdb.h>
#include <unordered_set>


#include "lf.h"

using std::cout;
using std::endl;

namespace loco {

// setup common to message tx and rx
inline void lf_msg::calc_pointers() {
    char* limit = ((char*) header + MAX_MSG_LEN);
    words = (uint64_t*) ((char*) header + sizeof(hdr));
    assert(words < (uint64_t*) limit);
    str_off = (uint32_t*) ((char*) words + header->num_word * sizeof(uint64_t));
    if (base_string_addr() > limit) {
        throw std::runtime_error("Not enough space for fixed structures!");
    }
}

// receive constructor: parse the wire format
lf_msg::lf_msg(void* buf, uint32_t len, lf_msgpool* mp) : msg_pool(mp) {
    header = (hdr*) buf;
    calc_pointers();
    next_str = header->num_str + 1; // mark this as a recieved message
    msg_len = len;
}

void lf_msg::allocate(uint64_t tp, uint32_t n_word, uint32_t n_str, size_t rcount) {
    assert(!header->num_str);
    header->type = tp;
    header->num_word = n_word;
    header->num_str = n_str;
    calc_pointers();
    msg_len = leading_fixed_size();
    msg_pool->set_refcnt((void*) header, rcount);
}    

// send the message to this peer 
void lf_msg::send_to (lf_peer* remote, lf_events* events) {
    if (next_str == header->num_str + 1) {
        throw std::runtime_error("Trying to send a recieved message!");
    } else if (next_str < header->num_str) {
        throw std::runtime_error(
                "Trying to send a message without setting all of the strings!");
    }
    assert(msg_len < MAX_MSG_LEN);
    remote->post_msg((const void*) header, msg_len, msg_pool);
}

// allocate the tx/rx buffers for this endpoint, and setup metadata
lf_msgpool::lf_msgpool (lf_device& dev) {
    void* buf = mmap(NULL, POOL_LEN, PROT_READ | PROT_WRITE,
            MSGBUF_MAP_FLAGS, -1, 0);
    if (buf == MAP_FAILED) {
        throw sys_error(errno, "Failed to allocate message buffer");
    }

    buf_mr = ibv_reg_mr(dev.pd, buf, POOL_LEN, MSGBUF_ACCESS); 
    if (!buf_mr) {
        throw sys_error(errno, "Failed to register message buffer MR");
    }

    base = (uintptr_t) buf;
    free_set.set_all();
}

const char* LOCO_PORT_NUMBER = "37683";
//const char* LOCO_PORT_NUMBER = NULL; // for infiniband

// Data sent across the network for a connection
struct ep_param {
    uint64_t id;
    uint64_t rank;
};

// common code for accepting primary and thread connections
void lf_peer::accept_conn(rdma_cm_event* event, lf_msgpool* msg_pool) {
    lf_events& events = net.get_events();
    lf_device& dev = net.get_device();

    int s = rdma_create_qp(event->id, dev.pd,
        const_cast<ibv_qp_init_attr*>(events.init_attr()));
    if (s != 0) {
        throw sys_error(errno, "Error attaching qp to recieved connection");
    }
    if (msg_pool) rxbuf_fill(*msg_pool);

    // TODO: check resource requests locally
    rdma_conn_param cp = {
        .private_data = NULL,
        .private_data_len = 0,
        .responder_resources = event->param.conn.responder_resources,
        .initiator_depth = event->param.conn.initiator_depth,
        .flow_control = event->param.conn.flow_control,
        .retry_count = 0,
        .rnr_retry_count = MAX_MSG_RETRY,
        .srq = 0,
        .qp_num = 0 // ??
    }; 

    s = rdma_accept(event->id, &cp);
    if (s != 0) {
        throw sys_error(errno, "Error accepting primary connection");
    }
}

// Constructor which accepts an incoming connection
lf_peer::lf_peer(uint32_t id, rdma_cm_id* cm_id, lf_network& n,
        rdma_cm_event* event, lf_msgpool* msg_pool) : net(n)
{
    node_id = (uint32_t) id;
    msg_ep = cm_id;
    thr_ep_info* epi = new thr_ep_info(msg_ep);
    [[maybe_unused]] auto emplit = 
        thr_eps.try_emplace(net.get_cons_thr(), epi);
    assert(emplit.second);
    lf_events& events = net.get_events();
    lf_device& dev = net.get_device();
    events.bind_ep(msg_ep);

    // resolve the peer address, so that threads can initiate
    // new outgoing connections to the peer
    rdma_addrinfo hints;
    memset((void*) &hints, 0, sizeof(rdma_addrinfo));
    hints.ai_family = AF_INET;
    hints.ai_qp_type = IBV_QPT_RC;
    hints.ai_port_space = RDMA_PS_TCP;
    char host[NI_MAXHOST];
    sockaddr* sa = rdma_get_peer_addr(msg_ep);
    int s = getnameinfo(sa, sizeof(sockaddr), host, NI_MAXHOST, NULL, 0, 0);
    if (s != 0) {
        std::string what = "Error getting address from incoming connection: ";
        what += gai_strerror(s);
        throw std::runtime_error(what);
    }
    DPRINTF("peer: new incoming connection from host %s", host);

    s = 0;
    s = rdma_getaddrinfo(host, LOCO_PORT_NUMBER, &hints, &peer_addr);
    if (s != 0) {
        throw sys_error(errno, "Error resolving addr for incoming connection");
    }    
    accept_conn(event, msg_pool);
    
    state = STATE_ACCEPTED;
}

void lf_peer::add_subconn(rdma_cm_event* event) {
    ep_lock.lock();
    if (state != STATE_READY) {
        throw std::runtime_error(
            "Cannot add secondary connections until the primary is ready!");
    }

    accept_conn(event, NULL);

    inprog_eps.insert(event->id);
    ep_lock.unlock();
}

// initiate a connection attempt to the peer
void lf_peer::try_connect () {
    ep_lock.lock();
    assert(msg_ep && state == STATE_DOWN);
    uint32_t local_id = net.get_local_id();
    ep_param param = {.id = (uint64_t) local_id, .rank = 0ul};
    lf_device& dev = net.get_device();

    assert(dev.attr().max_qp_rd_atom < 256
        && dev.attr().max_qp_init_rd_atom < 256);

    rdma_conn_param cp = {
        .private_data = (void*) &param,
        .private_data_len = sizeof(ep_param),
        .responder_resources = (uint8_t) dev.attr().max_qp_init_rd_atom,
        .initiator_depth = (uint8_t) dev.attr().max_qp_rd_atom,
        .flow_control = (unsigned char)
            ((dev.attr().device_cap_flags & IBV_DEVICE_MANAGED_FLOW_STEERING) 
                    ? 1u : 0u),
        .retry_count = 0,
        .rnr_retry_count = MAX_MSG_RETRY,
        .srq = 0,
        .qp_num = 0
    };

    int s = rdma_connect(msg_ep, &cp);
    if (s != 0) {
        throw sys_error(errno, "Error initiating connection");
    }
    state = STATE_INITIATED;
    ep_lock.unlock();
}

void lf_peer::_rdmacm_close_endpoint(rdma_cm_id* ep) {
    if (state != STATE_SHUTDOWN && state != STATE_FAILED) {
        throw std::runtime_error("Peer hung up unexpectedly!");
    }

    assert(ep->qp);
    rdma_destroy_qp(ep);
    rdma_destroy_ep(ep);
}   

void lf_peer::_epi_close_endpoint(thr_ep_info* epi) {
    _rdmacm_close_endpoint(epi->ep);
    if (epi->ep == msg_ep) msg_ep = NULL;
    delete epi;
}

bool lf_peer::_close_endpoint(rdma_cm_id* ep) {
    bool empty = (unbound_eps.size() + thr_eps.size()) <= 1;
    for (auto it = unbound_eps.begin(); it != unbound_eps.end(); ++it) {
        if (ep == *it) {
            _rdmacm_close_endpoint(ep);
            unbound_eps.erase(it);
            assert(!empty || !msg_ep);
            return empty;
        }
    }

    for (auto it = thr_eps.begin(); it != thr_eps.end(); ++it) {
        thr_ep_info* epi = it->second;
        if (ep == epi->ep) {
            _epi_close_endpoint(epi);
            thr_eps.erase(it);
            assert(!empty || !msg_ep);
            return empty;
        }
    }

    // TODO: what to do with inprog eps? probably fine to just crash for now
    throw std::runtime_error("Closing unknown endpoint!");
}

void lf_peer::close_all_endpoints() {
    ep_lock.lock();
    for (rdma_cm_id* ep : unbound_eps) {
        _rdmacm_close_endpoint(ep);
    }
    unbound_eps.clear();

    for (auto kv : thr_eps) {
        _epi_close_endpoint(kv.second);
    }
    thr_eps.clear();

    assert(!msg_ep);
    ep_lock.unlock();
}

timespec lf_peer::defer_reconn (lf_msgpool* msg_pool) {
    // destroy and recreate the endpoint
    ep_lock.lock();
    assert(state == STATE_FAILED && peer_addr && msg_ep);
    bool empty = _close_endpoint(msg_ep);
    assert(empty && !msg_ep);
    state = STATE_DOWN;

    lf_events& events = net.get_events();
    lf_device& dev = net.get_device();

    int s = rdma_create_ep(&msg_ep, peer_addr, dev.pd, 
            const_cast<ibv_qp_init_attr*>(events.init_attr()));
    if (s != 0) {
        throw sys_error(errno, "Error recreating endpoint");
    }
    thr_ep_info* epi = new thr_ep_info(msg_ep);
    [[maybe_unused]] auto emplit = 
        thr_eps.try_emplace(net.get_cons_thr(), epi);
    assert(emplit.second);

    events.bind_ep(msg_ep);
    assert(msg_pool);
    rxbuf_fill(*msg_pool);
    ep_lock.unlock();
    DPRINTF("network: Recreated endpoint for reconn to peer %u", node_id);

    return clock_now() + RECONN_WAIT_TIME;
}

// Constructor which initiates a new connection
lf_peer::lf_peer(uint32_t id, lf_network& n, const std::string& hostname,
                    rdma_addrinfo* hints, lf_msgpool* msg_pool) 
        : net(n), node_id(id)
{
    // resolve peer address
    assert(!peer_addr);
    int s = rdma_getaddrinfo(hostname.c_str(), LOCO_PORT_NUMBER, hints,
            &peer_addr);
    if (s != 0) {
        throw sys_error(s, "Could not resolve peer address");
    }
    lf_device& dev = net.get_device();
    lf_events& events = net.get_events();

    s = rdma_create_ep(&msg_ep, peer_addr, dev.pd, 
        const_cast<ibv_qp_init_attr*>(events.init_attr()));
    if (s != 0) {
        throw sys_error(errno, "Could not create primary ep");
    }
    events.bind_ep(msg_ep);
    // the message ep is also used as the RDMA qp for the thread
    // calling the constructor
    thr_ep_info* epi = new thr_ep_info(msg_ep);
    [[maybe_unused]] auto emplit = 
        thr_eps.emplace(net.get_cons_thr(), epi);
    assert(emplit.second);

    if (msg_pool) rxbuf_fill(*msg_pool);
    
    try_connect();
}

void lf_peer::drain_msg_queue (lf_msgpool* mp) {
    uint32_t lkey = mp->lkey();
    mq_lock.lock();
    assert(!msg_queue.empty());
    bool send_more = true;
    while (!msg_queue.empty() && send_more) {
        iovec& iov = msg_queue.front();
        send_more = _try_post(iov.iov_base, iov.iov_len, lkey, *mp);
        if (send_more) msg_queue.pop();
    }

    if (!msg_queue.empty()) {
        timespec until = clock_now() + RESEND_WAIT_TIME;
        net.get_events().defer_work(manager_drain_peer, (void*) this, until);
    }
    mq_lock.unlock();
}

// allocate a batch of rx buffers so that rx_posted == MAX_RX_POST
void lf_peer::rxbuf_fill (lf_msgpool& msg_pool) {
    mq_lock.lock();
    size_t count = MAX_RX_POST - rx_posted.load(std::memory_order_acquire);
    if (count < MIN_RX_POST) {
        // it is possible to get spuriously queued in here after another thread
        // has already done the filling
        mq_lock.unlock();
        return;
    }

    if (rx_expected_flush > 0) {
        DPRINTF("Warning: %u flushes outstanding on peer when filling rxbufs",
                rx_expected_flush);
    }

    size_t extra_stack =
        (sizeof(ibv_sge) * sizeof(ibv_recv_wr)) * count;
    ibv_sge* sgevec = (ibv_sge*) alloca(extra_stack);
    ibv_recv_wr* wrvec = (ibv_recv_wr*) &sgevec[count];

    msg_pool.alloc_bufs_sge(sgevec, count);
    for (size_t i = 0; i < count; ++i) {
        if (i > 0) {
            wrvec[i-1].next = &wrvec[i];
        }

        size_t buf_idx = msg_pool.buf_to_idx((void*) sgevec[i].addr);
        wrvec[i].wr_id = encode_bufpeer(this, buf_idx);
        wrvec[i].sg_list = &sgevec[i];
        wrvec[i].num_sge = 1;
    }
    wrvec[count-1].next = NULL;

    ibv_recv_wr* bad_wr = NULL;
    int s = ibv_post_recv(msg_ep->qp, wrvec, &bad_wr);
    if (s != 0) {
        throw sys_error(s, "Failed to post rx buffers");
    }

    // note that rx_posted may not be equal to MAX_RX_POST after this add,
    // because we can continue to receive messages while posting new buffers
    rx_posted.fetch_add(count, std::memory_order_acq_rel);
    DPRINTF("peer: posted %zu rx buffers to node %u\n", count, node_id);
    mq_lock.unlock();
}

lf_peer::thr_ep_info* lf_peer::create_thr_epi() {
    assert(peer_addr && state == STATE_READY);

    ep_lock.lock();
    lf_device& dev = net.get_device();
    lf_events& events = net.get_events();

    rdma_cm_id* ep;
    if (!unbound_eps.empty()) {
        ep = unbound_eps.back();
        unbound_eps.pop_back();
        DPRINTF("Thread %lx takes unbound endpoint %p for peer %u",
            pthread_self(), ep, node_id);
    } else {
        int s = rdma_create_ep(&ep, peer_addr, dev.pd, 
            const_cast<ibv_qp_init_attr*>(events.init_attr()));
        if (s != 0) {
            throw sys_error(errno, "Could not create thread ep");
        }
        ep_param param = 
            {.id = (uint64_t) net.get_local_id(), .rank = nqp_rank++};
        DPRINTF("Thread %lx creates endpoint %p with rank %lu for peer %u",
            pthread_self(), ep, param.rank, node_id);

        rdma_conn_param cp = {
            .private_data = (void*) &param,
            .private_data_len = sizeof(ep_param),
            .responder_resources = (uint8_t) dev.attr().max_qp_init_rd_atom,
            .initiator_depth = (uint8_t) dev.attr().max_qp_rd_atom,
            .flow_control = (unsigned char)
                ((dev.attr().device_cap_flags & IBV_DEVICE_MANAGED_FLOW_STEERING) 
                        ? 1u : 0u),
            .retry_count = 0,
            .rnr_retry_count = 0,
            .srq = 0,
            .qp_num = 0
        };
    
        // since we have not yet bound the ep to the eq,
        // this call will block until completion
        ep_lock.unlock();
        s = rdma_connect(ep, &cp);
        if (s != 0) {
            throw sys_error(errno, "Error creating secondary connection");
        }
        events.bind_ep(ep);
        ep_lock.lock();
    }

    thr_ep_info* epi = new thr_ep_info(ep);

    auto emplit = thr_eps.try_emplace(pthread_self(), epi);
    if (!emplit.second) {
        throw std::runtime_error("Duplicate thread ep");
    }
    ep_lock.unlock();
    return epi;
}

// Post a buffer to be sent to this peer
void lf_peer::post_msg (const void* buf, size_t len, lf_msgpool* mp) {
    uint32_t lkey = mp->lkey();
    mp->xfrm_lazy_buf(buf, len);
    lf_events& events = net.get_events();

    mq_lock.lock();
    if (state == STATE_DOWN || state == STATE_SHUTDOWN) {
        throw std::runtime_error("Endpoint is not in ready state!");
    }

    bool need_enq = !msg_queue.empty();
    if (!need_enq) {
        need_enq = ! _try_post(buf, len, lkey, *mp);
        if (need_enq) {
            // schedule the queue drain
            DPRINTF("peer: peer %u scheduling queue drain", node_id);
            timespec until = clock_now() + RESEND_WAIT_TIME;
            events.defer_work(manager_drain_peer, (void*) this, until);
        }
    }

    if (need_enq) {
        DPRINTF("peer: peer %u deferring message %p", node_id, buf);
        // enqueue this message
        iovec iov = {
            .iov_base = const_cast<void*>(buf), 
            .iov_len = len
        };
        msg_queue.push(iov);
    }

    mq_lock.unlock();
}

void lf_peer::post_rdma(ibv_send_wr* wr, bool unfenced) 
{
#ifdef LOCO_DUPLICATE_WRID_CHECK
    ep_lock.lock();
    auto emplit = dup_checker.emplace(wr->wr_id);
    assert(emplit.second && "Duplicate wrid!");
#else
    ep_lock.lock_shared();
#endif
    thr_ep_info* epi;
    const auto f_it = thr_eps.find(pthread_self());
    if (f_it != thr_eps.end()) {
        epi = f_it->second;
    } else {
        ep_lock.unlock(); // create_thr_epi takes ep_lock exclusive
        epi = create_thr_epi();
        ep_lock.lock_shared();
    }
    assert(epi->ep->qp);
    ibv_send_wr* bad_wr = NULL;
    int s;
    do {
        s = ibv_post_send(epi->ep->qp, wr, &bad_wr);
    } while (s == ENOMEM);
    if (s != 0) {
        throw sys_error(s, "Error posting work request");
    }
    DPRINTF("peer: node %p ep %p sets unfenced to %s",
        this, epi->ep, ((unfenced) ? "TRUE" : "FALSE"));
    epi->unfenced.store(unfenced, std::memory_order_release);
    DPRINTF("Thread %lx posted wrid %lu (wr %p) to peer %u", 
        pthread_self(), wr->wr_id, wr, node_id);

#ifdef LOCO_DUPLICATE_WRID_CHECK
    if (dup_checker.size() == DUP_CHECKER_WIDTH) {
        dup_checker.clear();
    }
#endif
    ep_lock.unlock();
}

void lf_peer::try_set_fence_mr(uint64_t vaddr, uint32_t rkey) {
    ep_lock.lock();
    if (!fence_mr) {
        fence_mr = std::make_pair(vaddr, rkey);
    }
    ep_lock.unlock();
}

// the top half takes the ep lock shared and counts the number
// of fence operations required, then returns that without unlocking
// UNLESS no fences are required
size_t lf_peer::fence_all_th() {
    ep_lock.lock_shared();

    size_t fence_count = 0;
    for (auto it = thr_eps.begin(); it != thr_eps.end(); ++it) {
        thr_ep_info* epi = it->second;
        if (epi->unfenced.load(std::memory_order_acquire)) ++fence_count;
    }

    DPRINTF("peer: %p counted %lu endpoints needing fences",
        this, fence_count);
    if (!fence_count) ep_lock.unlock();
    return fence_count;
}

// the bottom half posts the fence operations using the allocated wrids
void lf_peer::fence_all_bh(wrid_set::iterator_impl& w_it) {
    assert((bool) fence_mr);
    ibv_send_wr zlr_wr;
    zlr_wr.next = NULL;
    zlr_wr.sg_list = NULL;
    zlr_wr.num_sge = 0;
    zlr_wr.opcode = IBV_WR_RDMA_READ;
    zlr_wr.send_flags = IBV_SEND_SIGNALED;
    zlr_wr.wr.rdma.remote_addr = fence_mr->first;
    zlr_wr.wr.rdma.rkey = fence_mr->second;

    for (auto it = thr_eps.begin(); it != thr_eps.end(); ++it) {
        thr_ep_info* epi = it->second;
        if (epi->unfenced) {
            zlr_wr.wr_id = *w_it;
            ibv_send_wr* bad_wr;
            int s;
            do {
                s = ibv_post_send(epi->ep->qp, &zlr_wr, &bad_wr);
            } while (s == ENOMEM);
            if (s != 0) {
                throw sys_error(s, "Error posting work request");
            }

            DPRINTF("peer: %p posted fence to ep %p wrid %lu",
                this, epi->ep, zlr_wr.wr_id);

            ++w_it;
        }
    }
            
    ep_lock.unlock();
}
        
lf_events::lf_events(lf_device& dev) {
    e_queue = rdma_create_event_channel();
    if (!e_queue) {
        throw sys_error(errno, "Error creating event channel");
    }

    // make event channel non-blocking
    int ec_flags = fcntl(e_queue->fd, F_GETFL);
    if (ec_flags == -1) {
        throw sys_error(errno, "Error getting equeue flags");
    }
    ec_flags |= O_NONBLOCK;
    int s = fcntl(e_queue->fd, F_SETFL, ec_flags);
    if (s != 0) {
        throw sys_error(errno, "Error setting O_NONBLOCK on equeue");
    }

    c_queue = ibv_create_cq(dev.dev, dev.attr().max_cqe, (void*) this,
        NULL, 0);
    if (!c_queue) {
        throw sys_error(errno, "Error creating CQ");
    }

    // fill out qp attribute structure
    init_attrs.qp_context = NULL;
    init_attrs.send_cq = c_queue;
    init_attrs.recv_cq = c_queue;
    init_attrs.srq = NULL;
    init_attrs.cap = DEFAULT_QP_CAP;
    init_attrs.qp_type = IBV_QPT_RC;
    init_attrs.sq_sig_all = 0;

    // set up async management structures
    free_ebufs.set_all();
    timed_free.set_all();
}

bool lf_peer::contains(rdma_cm_id* ep) {
    ep_lock.lock_shared();
    bool found = false;
    for (rdma_cm_id* uep : unbound_eps) {
        if (ep == uep) {
            found = true;
            break;
        }
    }

    if (!found) {
        for (auto it = thr_eps.begin(); it != thr_eps.end(); ++it) {
            if (ep == it->second->ep) {
                found = true;
                break;
            }
        }
    }

    if (!found) {
        for (rdma_cm_id* iep : inprog_eps) {
            if (ep == iep) {
                found = true;
                break;
            }
        }
    }

    ep_lock.unlock_shared();
    return found;
}

bool lf_events::pop_work (void* object) {
    std::unique_lock ulock (work_lock);
   
    if (!work_full) {
        while (!worker_exit && (work_tail == work_head)) {
            work_cv.wait(ulock);
        }
    }
    if (worker_exit) {
        // shutting down
        ulock.unlock();
        return false;
    }

    // dequeue an entry
    size_t mi = work_head;
    ++work_head;
    if (work_head == WORK_Q_SIZE) work_head = 0;
    if (work_full) work_full = false;

    // copy it to the local frame
    void* arg = work_q[mi].work_arg;
    work_func_t work_func = work_q[mi].work_func;
    assert(arg && work_func);
    work_q[mi].work_arg = NULL;
    work_q[mi].work_func = NULL;
    ulock.unlock();

    DPRINTF("work_q: POP buf: %p idx: %zu", arg, mi);

    // do the work
    work_func(object, arg);

    return true;
}

void lf_events::_push_work (work_func_t wfunc, void* arg) {
    if (work_full) {
        throw std::runtime_error("Exhausted work queue!");
    }

    size_t mi = work_tail;
    ++work_tail;
    if (work_tail == WORK_Q_SIZE) work_tail = 0;
    if (work_tail == work_head) work_full = true;

    DPRINTF("work_q: alloc ebuf: %p idx: %zu", arg, mi);

    work_q[mi].work_arg = arg;
    work_q[mi].work_func = wfunc;
}

void lf_events::push_work_items (work_func_t* wfuncs, void** args, size_t count) {
    work_lock.lock();
    assert(count > 0);
    for (size_t i = 0; i < count; ++i) {
        _push_work(wfuncs[i], args[i]);
    }
    work_lock.unlock();

    for (size_t i = 0; i < count; ++i) {
        work_cv.notify_one();
    }
}

void lf_events::defer_work(work_func_t wfunc, void* arg, timespec when) {
    timed_lock.lock();
    auto it = timed_free.begin();
    if (it == timed_free.end()) {
        throw std::runtime_error("Exhausted timed queue pool!");
    }
    // get a linked list node from the pool
    size_t mi = *it;
    assert(!timed_pool[mi].next);
    timed_free.remove(mi);
    timed_work_item& item = timed_pool[mi];
    
    assert(!item.w.work_func);
    item.w.work_func = wfunc;
    assert(!item.w.work_arg);
    item.w.work_arg = arg;
    item.t = when;

    timed_work_item* tail = timed_tail;
    DPRINTF("defer_q: Defer entry %zu until %ld.%ld", mi, when.tv_sec, when.tv_nsec);
    if (tail != NULL) {
        // find our place in the list
        timed_work_item* prev = NULL;
        while (tail && tail->t < when) {
            prev = tail;
            tail = tail->next;
        }
        
        // link 
        if (tail != NULL) {
            if (prev != NULL) {
                prev->next = &item;
                item.next = tail;
            } else { // we are the new tail (sooner than all others)
                item.next = timed_tail;
                timed_tail = &item;
            }
        } else { // we are the head (all others sooner than us)
            assert(!prev->next);
            prev->next = &item;
        }
    } else { // queue is currently empty, become the tail
        timed_tail = &item;
        item.next = NULL;
    }
    timed_lock.unlock();
}

void lf_events::try_deferred_work () {
    // find the our cut in the deferred queue
    timed_lock.lock();
    if (!timed_tail) {
        timed_lock.unlock();
        return;
    }

    timespec nauu = clock_now();
    size_t count = 0;
    timed_work_item* tail = timed_tail;
    // iterate until tail's time is in the future, or there are no more nodes
    while (tail && tail->t < nauu) {
        tail = tail->next;
        ++count;
    }

    timed_work_item* done_tail = (tail == timed_tail) ? NULL : timed_tail;
    timed_tail = tail;
    timed_lock.unlock();

    if (count == 0) return;

    // allocate extra stack for passing entries between queues
    size_t extra_stack = count * sizeof(work_func_t) + count * sizeof(void*);
    work_func_t* wfuncs = (work_func_t*) alloca(extra_stack);
    void** args = (void**) &((char*) wfuncs)[count * sizeof(work_func_t)];
    
    // pass the cut off work items to the normal work queue,
    // resetting ll entries as we go
    tail = done_tail;
    for (size_t i = 0; i < count; ++i) {
        assert(tail);
        wfuncs[i] = tail->w.work_func;
        args[i] = tail->w.work_arg;

        done_tail = tail;
        tail = tail->next;
        done_tail->next = NULL;
        done_tail->w.work_func = NULL;
        done_tail->w.work_arg = NULL;
        size_t mi = ((char*) done_tail - (char*) &timed_pool[0]) / sizeof(timed_work_item);
        timed_lock.lock();
        timed_free.insert(mi);
        timed_lock.unlock();
        DPRINTF("defer_q: Entry %zu ready", mi);
    }

    push_work_items(wfuncs, args, count);
}

// TODO: statics bad
static std::array<ibv_wc, lf_events::MAX_POLL_BATCH> poll_batch;
size_t lf_events::dequeue_comps (ibv_wc** wc_out) {
    int s = ibv_poll_cq(c_queue, MAX_POLL_BATCH, poll_batch.data());
    assert((size_t)s <= MAX_POLL_BATCH);

    if (s == 0) {
        return 0;
    } else if (s > 0) {
        *wc_out = poll_batch.data();
        return (size_t) s;
    } else throw sys_error(s, "Error polling completions");
}

rdma_cm_event* lf_events::dequeue_event () {
    rdma_cm_event* ev_out = NULL;
    event_lock.lock();
    int s = rdma_get_cm_event(e_queue, &ev_out);
    event_lock.unlock();
    if (s == 0) {
        assert(ev_out);
        return ev_out;
    } else {
        assert(s == -1);
        if (errno == EAGAIN) return NULL;
        else throw sys_error(errno, "Error getting event");
    }
}

void lf_network::handle_connreq (rdma_cm_event* event, lf_msgpool* msg_pool) 
{
    lock.lock();
    ep_param param = *(ep_param*) event->param.conn.private_data;
    DPRINTF("network: ebuf %p delivers connreq with id %lu rank %lu",
            event, param.id, param.rank);

    rdma_cm_id* cm_id = event->id;

    if (param.id != local_id) {
        if (param.rank == 0) {
            lf_peer* remote = new lf_peer((uint32_t) param.id, cm_id, 
                                                *this, event, msg_pool); 
            auto emplit = peers.try_emplace(remote->get_id(), remote);
            if (!emplit.second) {
                throw std::runtime_error("Recieved duplicate primary connection!");
            }
            peer_set.insert(remote->get_id());
        } else {
            auto f_it = peers.find(param.id);
            if (f_it == peers.end()) {
                throw std::runtime_error(
                    "Recieved secondary connection to nonexistent peer");
            }
            f_it->second->add_subconn(event);
        }
    } else { // we maintain both sides of the loopback connection,
             // but the initiator (the ep in the map) is used for both
             // send and recv comms, local_rx is just a placeholder
        if (param.rank == 0) {
            assert(!local_rx && peers.find(local_id) != peers.end());
            local_rx = new lf_peer((uint32_t) param.id, cm_id, *this, event, NULL);
        } else {
            local_rx->add_subconn(event);
        }
    }
    lock.unlock();
}

void lf_network::init(lf_msgpool* msg_pool, 
        const std::map<uint32_t, std::string>& hosts) 
{ 
    // get local addr for passive EP
    // TODO: restrict to numerichost, put IPs in the host list
    const std::string& my_hostname = hosts.at(local_id);
    rdma_addrinfo hints;
    memset((void*) &hints, 0, sizeof(rdma_addrinfo));
    hints.ai_flags = RAI_PASSIVE;
    hints.ai_family = AF_INET;
    hints.ai_qp_type = IBV_QPT_RC;
    hints.ai_port_space = RDMA_PS_TCP;
    
    rdma_addrinfo* res;
    int s = rdma_getaddrinfo(my_hostname.c_str(), LOCO_PORT_NUMBER, &hints, &res);
    if (s != 0) {
        throw sys_error(errno, "Error in local address lookup");
    }

    // open passive endpoint to accept connections
    const ibv_qp_init_attr* iattr = events.init_attr();
    assert(iattr->send_cq && iattr->recv_cq);
    s = rdma_create_ep(&passive_endpoint, res, dev.pd, 
        const_cast<ibv_qp_init_attr*>(iattr));
    if (s != 0) {
        throw sys_error(errno, "Failed to create passive ep");
    }
 
    // bind to eq and start listening
    events.bind_ep(passive_endpoint);
    s = rdma_listen(passive_endpoint, RDMA_LISTEN_PERNODE * hosts.size());
    if (s != 0) {
        throw sys_error(s, "Failed to listen on passive ep");
    }

    rdma_freeaddrinfo(res);
    hints.ai_flags &= ~RAI_PASSIVE; // reuse hints for active connections
    
    // connect to all listed nodes with an ID less than our own, as well as 
    // connecting to ourself for loopback comms
    // this process runs concurrently with connection requests from higher-ID nodes
    for (auto it = hosts.begin(); it != hosts.end(); ++it) {
        uint32_t id = it->first;
        if (id > local_id) continue;

        // insertion of the peer into the table must be atomic wrt initiating connection
        lock.lock();
        lf_msgpool* mp = (id == local_id) ? NULL : msg_pool;
        lf_peer* remote = new lf_peer(id, *this, it->second, &hints, mp);

        auto emplit = peers.try_emplace(id, remote);
        if (!emplit.second) {
            throw std::runtime_error("Initiating duplicate connection!");
        }
        peer_set.insert(it->first);
        lock.unlock();
    }
}

void lf_network::disconnect(lf_msgpool* msg_pool) {
    std::unique_lock ulock (lock);

    // close the PEP
    ssize_t s = rdma_destroy_id(passive_endpoint);
    if (s != 0) {
        throw sys_error(errno, "Error closing passive ep");
    }
     
    // close the loopback endpoints:
    // put both in the shutdown state, then close the rx side, and let the
    // resulting shutdown event clean up the tx side
    auto f_it = peers.find(local_id);
    assert(f_it != peers.end() && local_rx);
    lf_peer* local_tx = f_it->second;
    local_rx->bye();
    local_tx->bye();
    local_rx->close_all_endpoints();
    delete local_rx;
    local_rx = NULL;

    // send bye messages to all nodes with IDs less than our own
    size_t mcount = 0;
    for (uint32_t i = 0; i < local_id; ++i) {
        if (!peer_set.contains(i)) continue;
        ++mcount;
    }

    if (mcount) {
        // same message to all recipients (no contents)
        lf_msg bye_msg = msg_pool->alloc_msg();
        bye_msg.allocate(LOCO_MSG_REMOTE_BYE, 0, 0, mcount);

        for (uint32_t i = 0; i < local_id; ++i) {
            if (!peer_set.contains(i)) continue;
            lf_peer* remote = peers.at(i);
            bye_msg.send_to(remote, &events);
            remote->bye();
        }
        ulock.unlock();

        // wait for messages to send
        msg_pool->wait_for_msg(bye_msg);
        
        // delete recipient peer objects
        ulock.lock();
        for (uint32_t i = 0; i < local_id; ++i) {
            auto f_it = peers.find(i);
            if (f_it == peers.end()) continue;
            f_it->second->close_all_endpoints();
            peer_set.remove(i);
            delete f_it->second;
            peers.erase(f_it);
        }
    }

    // wait for higher-ID nodes to disconnect
    while (!peers.empty()) {
        exit_cv.wait(ulock);
    }
    ulock.unlock();
}

void lf_network::recv_bye (uint32_t node_id) {
    get_peer(node_id)->bye();
}

// Connection events only give us an endpoint pointer,
// so we have to find the peer in the map
decltype(lf_network::peers)::iterator
lf_network::_endpoint_to_peer(rdma_cm_id* ep) {
    auto it = peers.begin();
    for (; it != peers.end(); ++it) {
        if (it->second->contains(ep)) {
            return it;
        }
    }
    return peers.end();
}

void lf_network::handle_shutdown (rdma_cm_id* ep) {
    lock.lock();
    if (local_rx && local_rx->contains(ep)) {
        // local_rx is cleaned up by the main thread
        lock.unlock();
        return;
    }
        
    auto it = _endpoint_to_peer(ep);
    assert(it != peers.end() && "Missing endpoint for shutdown req");

    bool empty = it->second->close_endpoint(ep);
    if (empty) {
        peer_set.remove(it->first);
        delete it->second;
        peers.erase(it);
    }
    lock.unlock();
    if (empty) {
        exit_cv.notify_all();
    }
} 

lf_peer* lf_network::handle_established(rdma_cm_event* event) 
{
    lock.lock();
    rdma_cm_id* ep = event->id;
    lf_peer* remote;
    if (local_rx && local_rx->contains(ep)) {
        remote = local_rx;
    } else {
        auto it = _endpoint_to_peer(ep);
        assert(it != peers.end() && "Missing endpoint?");
        remote = it->second;
    }
    lock.unlock();

    if (remote->establish_conn(ep)) {
        return remote;
    } else return NULL;
}

size_t lf_network::fence_all_th(node_set& nodes) {
    lock.lock();
    if (nodes.empty()) nodes = peer_set;
    // do not need to send fences to ourself
    nodes.remove(local_id);

    size_t fence_count = 0;
    for (auto it = peers.begin(); it != peers.end(); ++it) {
        if (nodes.contains(it->first)) {
            size_t count = it->second->fence_all_th();
            if (!count) nodes.remove(it->first);
            fence_count += count;
        }
    }

    if (!fence_count) lock.unlock();
    return fence_count;
}

void lf_network::fence_all_bh(node_set nodes, wrid_set& wrids) {
    assert(!nodes.contains(local_id));

    auto w_it = wrids.begin();
    for (auto it = peers.begin(); it != peers.end(); ++it) {
        if (nodes.contains(it->first)) {
            it->second->fence_all_bh(w_it);
        }
    }
    assert(w_it == wrids.end());

    lock.unlock();
}
            

} // namespace loco
