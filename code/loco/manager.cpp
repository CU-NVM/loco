/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "manager.h"
#include "mem_ref.h"
#include "rdma_op.h"
#include <unordered_set>
#include <chrono>

namespace loco {
    
void memory_region::enable_loopback(manager& cm) {
    assert(!remote && !loopback);
    remote = cm.local_peer();
    loopback = true;
}

void memory_region::fill_wr (ibv_send_wr* wr, const rdma_op& op, 
        uint64_t wrid, uint64_t remote_off) const 
{
    if (!remote) {
        throw std::runtime_error("Must call enable_loopback to post ops to local MRs");
    }
    if (remote_off >= len) {
        throw std::runtime_error("Remote offset out of range!");
    }

    // fill out wr
    wr->opcode = op.opcode;
    wr->wr_id = wrid;
    wr->next = NULL;
    wr->num_sge = (int) op.num_sge;
    assert(wr->sg_list);
    memcpy((void*) wr->sg_list, (const void*) op.sges, 
        sizeof(ibv_sge) * op.num_sge);
    wr->send_flags = 0;

    uint64_t raddr = (uint64_t) vaddr + remote_off;
    switch (wr->opcode) {
    case IBV_WR_RDMA_READ:
    case IBV_WR_RDMA_WRITE:
        wr->wr.rdma.remote_addr = raddr;
        wr->wr.rdma.rkey = rkey;
        break;
    case IBV_WR_ATOMIC_FETCH_AND_ADD:
    case IBV_WR_ATOMIC_CMP_AND_SWP:
        wr->wr.atomic.remote_addr = raddr;
        wr->wr.atomic.compare_add = op.at_comp_add;
        wr->wr.atomic.swap = op.at_swap;
        wr->wr.atomic.rkey = rkey;
        break;
    default:
        throw std::runtime_error("Unhandled opcode");
    }
}

// deliver cached requests to a newly constructed local channel
void channel_request::satisfy(channel* chan) {
    for (auto it = join_args.begin(); it != join_args.end(); ++it) {
        std::string_view arg_sv = it->second;
        chan->join_request_to(it->first, arg_sv, join_mrs, chan->parent);
    }
}
// announce to peers that we have set up this channel locally,
// and are ready to connect to others' local instances.
void channel::join () {
    cm->chan_join(this);
}

// base channel constructor
channel::channel(channel* par, std::string comp_name, manager& manager, expect_info exp) : 
    parent(par), name(make_channel_name(parent, comp_name)),
    cm(&manager), expected(exp), args(), my_id(cm->my_id)
{
    if (parent) parent->add_child(this);
}

// Check if this channel and all of its descendants are ready,
// according to the expect rules above. Channels call this on their
// root ancestor whenever they receive a connect or join
bool channel::check_ready_status (bool parent_status) {
    c_lock();

    // establish our own status
    bool mystatus = false;
    if (expected.index() == CHAN_EXPECT_NONE) {
        mystatus = true;
    } else if (expected.index() == CHAN_EXPECT_PEER_COUNT) {
        // for either the peer count or peer set condition,
        // joined and connected must match exactly
        size_t conn_count = connected.count();
        mystatus = (conn_count == std::get<1>(expected) && joined == connected);
    } else if (expected.index() == CHAN_EXPECT_PEER_SET) {
        const node_set& exp = std::get<2>(expected);
        if (exp.empty()) {
            mystatus = (connected == cm->all_peers());
        } else {
            mystatus = (connected == exp);
        } 
        if (mystatus) mystatus = (joined == connected);
    } else { // inherited condition
        assert(expected.index() == CHAN_EXPECT_INHERITED && parent != NULL);
        mystatus = (parent_status && 
                connected == parent->connected && joined == parent->joined);
    }

    // check child statuses
    if (mystatus) {
        for (channel* child : children) {
            bool child_stat = child->check_ready_status(mystatus);
            if (!child_stat) {
                DPRINTF("registry: Channel %s is ready, but its child %s is not",
                    name.c_str(), child->name.c_str());
                mystatus = false;
                break;
            }
        }
    }

    c_unlock();

    // update flags as we go
    if (mystatus && !ready_flag.load()) {
        DPRINTF("registry: Channel %s became ready", name.c_str());
        ready_flag.store(true);
    }
    return mystatus;
}

void channel::join_request_to(uint32_t node_id, std::string_view args,
        const std::vector<mr_request>& j_mrs, channel* lock_limit)
{
    c_lock();

    assert(!joined.contains(node_id));

    if ((flags & CHANNEL_IFLAG_LIVE) && !(flags & CHANNEL_FLAG_LIVEJOIN))
    {
        std::string what = 
            "Cannot do live join on non-livejoin channel " + name;
        throw std::runtime_error(what);
    }

    // perform channel-specific setup 
    on_join_request(node_id, args);

    joined.insert(node_id);

    c_unlock();

    // respond to the join request
    cm->chan_connect(node_id, this, j_mrs);

    // update the ready status
    parent_status_update();
}

channel::~channel() noexcept(false) {}

// Join messages are laid out as follows:
// String 0 is the channel name
// String 1 is the channel args
// Strings 2+ are MR names
// Word 0 is the channel flags
// Words 1+ are MR flags
void registry::recv_join(uint32_t node_id, const lf_msg& msg) {
    chan_lock.lock();
    
    if (msg.get_num_str() != msg.get_num_word() + 1 || msg.get_num_str() < 2) {
        throw std::runtime_error("Malformed join message!");
    }

    std::string_view chan_name = msg.get_sv(0);
    std::string_view chan_args = msg.get_sv(1);
    uint64_t chan_flags = msg.get_word(0);
    std::vector<mr_request> join_mrs;

    for (size_t i = 2; i < msg.get_num_str(); ++i) {
        join_mrs.emplace_back(msg.get_sv(i), msg.get_word(i-1));
        join_mrs.back().requestors.insert(node_id);
    }

    auto f_it = chans.find(chan_name);
    if (f_it != chans.end()) {
        channel* chan = f_it->second;
        // channel join can be long-running, so unlock the registry before the call
        chan_lock.unlock();

        DPRINTF("registry: Deliver join from %u to channel %s in msg buf %p",
            node_id, chan->name.c_str(), msg.get_base());
        chan->join_request_to(node_id, chan_args, join_mrs);

        if (chan->ready_flag.load()) { 
            ready_cv.notify_all();
        }
    } else {
        // no local channel matches yet, cache the request
        auto f_it = chan_reqs.find(chan_name);
        if (f_it == chan_reqs.end()) {
            channel_request* chan_req = new channel_request;
            auto emplit = chan_reqs.emplace(chan_name, chan_req);
            assert(emplit.second);
            f_it = emplit.first;
        }
        f_it->second->append(node_id, chan_args, join_mrs, chan_flags);

        chan_lock.unlock();
        DPRINTF("registry: Cached join for unknown channel %s", chan_name.data());
    }
}

// Called once for each channel constructed locally. Records
// the channel in the registry and delivers any pending join requests.
// Returns the set of nodes which have completed peer_join_existing(),
// and thus need a join request sent. This set must be recorded
// atomically wrt adding the node to the registry.
node_set registry::chan_register (channel* chan)
{
    DPRINTF("registry: new channel %s", chan->name.c_str());
    chan_lock.lock();
    node_set joinable = joinable_peers;

    auto emplit = chans.emplace(chan->get_name(), chan);
    if (!emplit.second) {
        throw std::runtime_error("Registering duplicate channel!");
    }

    // if there are pending joins, deliver them to the newly constructed channel
    auto f_it = chan_reqs.find(chan->get_name());
    if (f_it != chan_reqs.end()) {
        channel_request* chan_req = f_it->second;
        chan_reqs.erase(f_it);
        chan_lock.unlock();

        chan_req->satisfy(chan);
        delete chan_req;
    } else {
        chan_lock.unlock();
    }

    return joinable;
}
    
// Prepare a join request for this channel to the given remote
// TODO: batching
void registry::prep_join(channel* chan, lf_peer* remote, lf_msg& msg,
    const std::string& arg)
{
    uint32_t r_id = remote->get_id();
#ifdef LOCO_CHECK_MSGS
    chan->set_join_sent(r_id);
#endif
    DPRINTF("registry: Preparing join for channel %s to peer %u in msg buf %p",
                chan->name.c_str(), r_id, msg.get_base());

    // count MRs
    uint64_t num_mr = 0;
    for (const join_mr_info& info : chan->join_mrs) {
        if (info.providers.empty() || info.providers.contains(r_id)) {
            ++num_mr;
        }
    }

    msg.allocate(LOCO_MSG_CHANNEL_JOIN, num_mr + 1, num_mr + 2, 1);
    msg.add_str(chan->get_name());
    msg.add_str(arg);
    
    msg.set_word(0, chan->flags);

    size_t w = 1;
    for (const join_mr_info& info : chan->join_mrs) {
        if (info.providers.empty() || info.providers.contains(r_id)) {
            msg.add_str(info.name);
            msg.set_word(w, info.flags);
            ++w;
        }
    }
    assert(w == msg.get_num_word());
}

// When a node first connects, send join requests for all local channels that
// have been constructed so far
void registry::peer_join_existing (lf_peer* remote, lf_msgpool* msg_pool, lf_events* events) {
    chan_lock.lock();
    // take a snapshot of the channel set, then release the lock to avoid deadlock issues
    size_t chans_to_join = chans.size();
    size_t mvec_len = sizeof(lf_msg)*chans_to_join;
    size_t extra_stack = mvec_len + sizeof(channel*)*chans_to_join;
    lf_msg* mvec = (lf_msg*) alloca(extra_stack);
    channel** cvec = (channel**) (((char*) mvec) + mvec_len);

    size_t i = 0;
    for (auto it = chans.begin(); it != chans.end(); ++it, ++i) {
        assert(i < chans_to_join);
        cvec[i] = it->second;
    }

    uint32_t r_id = remote->get_id();
    assert(!joinable_peers.contains(r_id));
    joinable_peers.insert(r_id);
    chan_lock.unlock();

    msg_pool->alloc_mmsg(mvec, chans_to_join);

    for (i = 0; i < chans_to_join; ++i) {
        prep_join(cvec[i], remote, mvec[i], cvec[i]->join_arg);
        mvec[i].send_to(remote, events);
    } 

}

            
// Connect message consists of the following:
// word 0 is the MR count
// words (1, 2, 3) are (rkey, size, vaddr) for MR 0
// and so on, for more MRs
// string 0 is the channel name
// string 1, if present, is the connect arg
void registry::recv_connect(lf_peer* remote, const lf_msg& msg) {
    // get message info
    std::string_view chan_name = msg.get_sv(0);
    std::string_view conn_arg;
    if (msg.get_num_str() == 2) {
        conn_arg = msg.get_sv(1);
    }
    
    // find requested channel
    chan_lock.lock();
    auto f_it = chans.find(chan_name);
    if (f_it == chans.end()) {
        throw std::runtime_error("Unknown channel specified in connect request!");
    }
    channel* chan = f_it->second;
    chan_lock.unlock();

    // create MRs
    uint64_t num_mr = msg.get_word(0);
    std::vector<memory_region*> conn_mrs;
    conn_mrs.reserve(num_mr);

    uint32_t r_id = remote->get_id();
    const std::vector<join_mr_info>& join_mrs = chan->join_mrs;

    size_t j = 0; // index into join_mrs
    for (size_t i = 0; i < num_mr; ++i, ++j) {
        // find next MR expected for this node
        while (j < join_mrs.size() && !join_mrs[j].providers.empty()
            && !join_mrs[j].providers.contains(r_id)) {++j;}
        if (j >= join_mrs.size()) {
            throw std::runtime_error("Too many MRs in connect request!");
        }

        size_t b = i*3 + 1; // first word is MR count
        uint64_t rkey = msg.get_word(b);
        uint64_t len = msg.get_word(b+1);
        uint64_t vaddr = msg.get_word(b+2);
        memory_region* nmr = new memory_region(remote, join_mrs[j].name, 
                                    join_mrs[j].flags, len, rkey, vaddr);
        conn_mrs.push_back(nmr);
    }
        
    // make sure we have matched all expected MRs
    while (j < join_mrs.size() && !join_mrs[j].providers.empty() 
        && !join_mrs[j].providers.contains(r_id)) {++j;}
    if (j < join_mrs.size()) {
        throw std::runtime_error("Not enough MRs in connect request!");
    }

    DPRINTF("registry: Deliver connect to channel %s from node %u in msg buf %p",
            chan->name.c_str(), r_id, msg.get_base());

    // channel-specific setup
    chan->connect_to(r_id, conn_mrs, conn_arg);
    
    // register new remote MRs
    std::pair<uint32_t, std::string> key;
    key.first = r_id;
    mr_lock.lock();
    for (memory_region* mr : conn_mrs) {
        key.second = mr->name;
        auto emplit = remote_mrs.try_emplace(key, mr);
        if (!emplit.second) { // maybe this isn't an error?
            throw std::runtime_error("Adding duplicate remote MR!");
        }
    }
    mr_lock.unlock();

    if (chan->ready_flag.load()) { 
        ready_cv.notify_all();
    }
}

// Called once for each response to a join request
void registry::prep_connect(channel* chan, uint32_t node_id,
        const std::vector<mr_request>& join_mrs, lf_msg& msg,
        const std::string& arg)
{
#ifdef LOCO_CHECK_MSGS
    chan->set_conn_sent(node_id);
#endif
    DPRINTF("registry: Preparing connect for channel %s to node %u in msg buf %p",
            chan->name.c_str(), node_id, msg.get_base());

    std::vector<memory_region*> conn_mrs;
    conn_mrs.reserve(join_mrs.size());

    mr_lock.lock();
    for (const mr_request& req : join_mrs) {
        if (!req.requestors.contains(node_id)) continue;

        auto f_it = local_mrs.find(req.name);
        if (f_it == local_mrs.end()) {
            throw std::runtime_error("Requested MR not found!");
        }
        memory_region* lmr = f_it->second;
        if (lmr->get_flags() != req.flags) {
            throw std::runtime_error("Requested MR flags do not match!");
        }

        conn_mrs.push_back(lmr);
    }
    mr_lock.unlock();

    uint64_t num_mrs = conn_mrs.size();
    size_t num_words = num_mrs * 3 + 1;
    size_t num_str = (arg.empty()) ? 1 : 2;
    msg.allocate(LOCO_MSG_CHANNEL_CONN, num_words, num_str, 1);
    msg.set_word(0, num_mrs);
    
    msg.add_str(chan->get_name());
    if (!arg.empty()) msg.add_str(arg);

    for (size_t i = 0; i < conn_mrs.size(); ++i) {
        size_t b = i*3 + 1;
        msg.set_word(b, conn_mrs[i]->get_rkey());
        msg.set_word(b+1, conn_mrs[i]->get_size()); 
        msg.set_word(b+2, (uint64_t) conn_mrs[i]->get_vaddr(true));
    }
}

bool registry::_all_ready () {
    bool ready = true;
    for (auto it = chans.begin(); it != chans.end(); ++it) {
        if (!it->second->ready_flag.load()) {
            ready = false;
            break;
        }
    }
    return ready;
}

// once the network is ready, clean up requests for channels we are not interested in
// should be called with chan_lock held
void registry::_prune_requests () {
    chan_reqs.clear();
}

void registry::wait_for_ready () {
    std::unique_lock stupid (chan_lock);

    if (chans.empty()) {
        throw std::runtime_error(
            "Must construct at least one channel before calling wait_for_ready");
    }
    while (!_all_ready()) {
        // TODO: there is some sort of race where we can miss the notification
        ready_cv.wait_for(stupid, std::chrono::seconds(1));
    }
    _prune_requests();
    
    // take a snapshot, then set the channels live after releasing the lock
    // TODO: repeatedly doing recurse_up_lock is inefficient for a task over all channels
    size_t chans_to_poke = chans.size();
    channel** cvec = (channel**) alloca(sizeof(channel*) * chans_to_poke); 
    size_t i = 0;
    for (auto it = chans.begin(); it != chans.end(); ++it, ++i) {
        assert(i < chans_to_poke);
        cvec[i] = it->second;
    }
    stupid.unlock();

    for (i = 0; i < chans_to_poke; ++i) {
        cvec[i]->set_live();
    }
}

class tempmem_pool {
    static constexpr size_t TEMPMEM_CHUNK = 64;
    static constexpr size_t NUM_CHUNKS = 512;

    memory_region* mr = NULL;
    uintptr_t mem = 0;
    uset<size_t, NUM_CHUNKS, false> free_chunks;

    size_t len_to_chunks(size_t len) {
        return (len / TEMPMEM_CHUNK) + ((len % TEMPMEM_CHUNK) ? 1 : 0);
    }

    public:
    void* alloc(size_t len, uint32_t& lkey) {
        assert(mr);
        if (free_chunks.empty()) {
            throw std::runtime_error("Thread-local tempmem exhausted");
        }
        size_t needed = len_to_chunks(len);
        size_t allocated = 1;
        auto it = free_chunks.begin();
        size_t idx = *it;
        size_t initial = idx;
        ++it;
        while (allocated < needed && it != free_chunks.end()) {
            if (idx+1 != *it) {
                initial = *it;
                allocated = 0;
            }
            idx = *it;
            ++allocated;
            ++it;
        }
        if (it == free_chunks.end() && allocated < needed) {
            throw std::runtime_error("Insufficient contiguous chunks in tempmem");
        }
        for (size_t i = initial; i < initial+allocated; ++i) {
            assert(free_chunks.contains(i));
            free_chunks.remove(i);
        }
        DPRINTF("tempmem: thread %lx allocates %lu chunks starting at %lu\n",
            pthread_self(), allocated, initial);
        lkey = mr->get_lkey();
        return (void*) (mem + TEMPMEM_CHUNK*initial);
    }

    void free(void* buf, size_t len) {
        assert(mr);
        uintptr_t bbuf = (uintptr_t) buf;
        if (bbuf < mem || bbuf + len > mem + TEMPMEM_CHUNK*NUM_CHUNKS) {
            throw std::runtime_error("Freed tempmem out of range!");
        }
        if ((bbuf % TEMPMEM_CHUNK)) {
            throw std::runtime_error("Freed tempmem not aligned!");
        }

        size_t idx = (bbuf - mem) / TEMPMEM_CHUNK;
        size_t freed = len_to_chunks(len);
        for (size_t i = idx; i < idx+freed; ++i) {
            assert(!free_chunks.contains(i));
            free_chunks.insert(i);
        }
        DPRINTF("tempmem: thread %lx frees %lu chunks starting at %lu\n",
            pthread_self(), freed, idx);
    }

    tempmem_pool(lf_device& dev) {
        std::string mr_name = "tempmem-";
        mr_name += std::to_string(pthread_self());
        mr = new memory_region(dev, mr_name, 0, TEMPMEM_CHUNK*NUM_CHUNKS);
        mem = (uintptr_t) mr->get_vaddr();
        for (size_t i = 0; i < NUM_CHUNKS; ++i) {
            free_chunks.insert(i);
        }
    }

    ~tempmem_pool() {
        delete mr;
    }

    tempmem_pool() = delete;
    tempmem_pool(const tempmem_pool&) = delete;
    tempmem_pool(tempmem_pool&&) = delete;

};

thread_local tempmem_pool* manager::temp_pool = NULL;

void* manager::get_tempmem(size_t len, uint32_t& lkey) {
    if (!temp_pool) temp_pool = new tempmem_pool(dev);
    return temp_pool->alloc(len, lkey);
}

void manager::free_tempmem(void* mem, size_t len) {
    assert(temp_pool);
    temp_pool->free(mem, len);
}

void loco_cq_thread(manager* cm) {
    pthread_setname_np(pthread_self(), "loco_cq");
    if (!thread_bind_cpu(0)) {
        throw std::runtime_error("Failed to bind dequeue thread to CPU");
    }
    cm->cq_loop();
}

void loco_eq_thread(manager* cm) {
    pthread_setname_np(pthread_self(), "loco_eq");
    cm->eq_loop();
}

void loco_worker_thread(manager* cm, unsigned idx) {
    std::string name = "loco_worker" + std::to_string(idx);
    pthread_setname_np(pthread_self(), name.c_str());
    cm->work_loop();
    cm->worker_exit[idx].store(true);
}

/* Ideally this would be static, but it needs to be visible to lf_peer */
void manager_drain_peer(void* self, void* p) {
    manager* cm = (manager*) self;
    lf_peer* peer = (lf_peer*) p;
    peer->drain_msg_queue(cm->msg_pool);
}

bool manager::wc_rma_opcode(ibv_wc_opcode opcode) {
    switch (opcode) {
    case IBV_WC_RDMA_WRITE:
    case IBV_WC_RDMA_READ:
    case IBV_WC_COMP_SWAP:
    case IBV_WC_FETCH_ADD:
        return true;
    case IBV_WC_BIND_MW:
    case IBV_WC_RECV_RDMA_WITH_IMM:
        throw std::runtime_error("Unexpected opcode in wc!");
    default:
        return false;
    }
}

// Handle events from the CQ (RMA completions, OOB send and recv events)
static constexpr size_t DUP_CHECKER_WIDTH = 1024;
void manager::handle_cq(ibv_wc* wc, size_t count) {
#ifdef LOCO_DUPLICATE_WRID_CHECK
    static std::unordered_set<uint64_t> dup_checker;
    static bool dup_checker_init = false;
    if (!dup_checker_init) {
        dup_checker.reserve(DUP_CHECKER_WIDTH);
        dup_checker_init = true;
    }
#endif

    for (size_t i = 0; i < count; ++i) {
        if (wc[i].status != IBV_WC_SUCCESS) {
            if (!handle_cq_error(&wc[i])) {
                std::string what = "Got bad completion: ";
                what += ibv_wc_status_str(wc->status);
                what += ", syndrome=";
                what += std::to_string(wc->vendor_err);
                throw std::runtime_error(what);
            }
        } else if (wc_rma_opcode(wc[i].opcode)) { // RMA completion, handle it in this thread
#ifdef LOCO_DUPLICATE_WRID_CHECK
            auto emplit = dup_checker.emplace(wc[i].wr_id);
            assert(emplit.second && "Completing duplicate wrid!");
#endif
            completions->add_tbd_wrid(wc[i].wr_id);

#ifdef LOCO_DUPLICATE_WRID_CHECK
            if (dup_checker.size() == DUP_CHECKER_WIDTH) {
                dup_checker.clear();
            }
#endif
        } else { // message event, pass to a worker
            // copy the wc out of the static polling array
            void* event_buf = events->get_ebuf();
            memcpy(event_buf, (void*) &wc[i], sizeof(ibv_wc)); 
            events->push_work(&manager::manager_do_msg_work, event_buf);
            DPRINTF("dq_loop: Delegating message in buf %p", event_buf); 
        }
    }
    completions->complete_tbd_wrids();
}

void manager::do_msg_work(void* event_buf) {
    ibv_wc* wc = (ibv_wc*) event_buf;
    if (wc->opcode == IBV_WC_SEND) { // free transmit buffer
        DPRINTF("worker: Ebuf %p marks msg buf %p ready for reuse",
            event_buf, (void*) wc->wr_id);
        msg_pool->tx_free((void*) wc->wr_id);
    } else { // receive message
        assert(wc->opcode == IBV_WC_RECV);
        do_recv_work(wc);
    }
    events->put_ebuf(event_buf);
}
   
void manager::do_recv_work(ibv_wc* wc) {
    // get buffer address and peer ID
    size_t buf_idx;
    uint32_t peer_id = lf_peer::decode_bufpeer(wc->wr_id, buf_idx);
    void* msg_buf = msg_pool->idx_to_buf(buf_idx);

    DPRINTF("worker: Ebuf %p delivers msg buf %p from peer %u",
        wc, msg_buf, peer_id);

    lf_msg msg_recv (msg_buf, wc->byte_len, msg_pool);
    lf_peer* remote = peers->get_peer(peer_id);
    remote->rx_notify(*msg_pool);

    switch(msg_recv.get_type()) {
    case LOCO_MSG_CHANNEL_JOIN:
        channels->recv_join(peer_id, msg_recv);
        break;
    case LOCO_MSG_CHANNEL_CONN: 
        channels->recv_connect(remote, msg_recv);
        break;
    case LOCO_MSG_REMOTE_BYE:
        peers->recv_bye(peer_id);
        break;
    default:
        throw std::runtime_error("Unknown OOB message type!");
    }

    msg_pool->rx_free(msg_recv);
}

// transition a new connection to the ready state and start joining channels
void manager::handle_established(rdma_cm_event* event) { 
    lf_peer* remote = peers->handle_established(event);
    if (remote && remote->get_id() != my_id) {
        channels->peer_join_existing(remote, msg_pool, events);
    }
}

static bool eq_event_nonerror(rdma_cm_event_type event) {
    switch (event) {
    case RDMA_CM_EVENT_CONNECT_REQUEST:
    case RDMA_CM_EVENT_ESTABLISHED:
    case RDMA_CM_EVENT_DISCONNECTED:
        return true;
    default:
        return false;
    }
}

// Handle a connection management event in a worker thread 
void manager::do_eq_work(void* event_buf) {    
    DPRINTF("worker: ebuf %p delivers CM event", event_buf);
    rdma_cm_event* event = (rdma_cm_event*) event_buf;
    if (eq_event_nonerror(event->event)) {
        switch (event->event) {
        case RDMA_CM_EVENT_CONNECT_REQUEST:
            peers->handle_connreq(event, msg_pool);
            break;
        case RDMA_CM_EVENT_ESTABLISHED:
            handle_established(event);
            break;
        case RDMA_CM_EVENT_DISCONNECTED: {
            // this event can get out of order with the bye message that
            // signals a clean shutdown, so we delay processing it for a bit
            rdma_cm_id* ep = event->id;
            timespec until = clock_now() + lf_network::PEER_CLOSE_WAIT;
            events->defer_work(manager_peer_shutdown, (void*) ep, until);
            break;
        }
        default: {
            std::string what = "Unknown/unhandled eq event: ";
            what += std::string(rdma_event_str(event->event));
            throw std::runtime_error(what);
        }
        }
    } else {
        if (!handle_eq_error(event)) {
            std::string what = "EQ error: ";
            what += rdma_event_str(event->event);
            throw std::runtime_error(what);
        }
    }
    events->ack_event(event);
}

bool manager::handle_cq_error(ibv_wc* err) {
    // there is one type of non-fatal CQ error:
    // when an endpoint is disconnected or closed for reconnection, 
    // posted recv buffers will be flushed and generate CQ errors.
    // we just need to return these to the global pool
    // 
    // this occurs on both graceful and forced shutdown - but forced shutdown
    // should trigger a different error on the eq path
    if (err->status != IBV_WC_WR_FLUSH_ERR) return false;

    size_t buf_idx;
    uint32_t peer_id = lf_peer::decode_bufpeer(err->wr_id, buf_idx);
    lf_peer* peer = peers->get_peer(peer_id);
    if (peer) peer->rx_flush_notify();
    
    msg_pool->direct_free(buf_idx);
    DPRINTF("dq_loop: Ignoring cq flush of buffer idx %zu from disconnected peer %u",
        buf_idx, peer_id); 
    return true;
}

void manager::defer_reconn (lf_peer* peer) {
    timespec until = peer->defer_reconn(msg_pool);
    events->defer_work(manager_peer_reconnect, (void*) peer, until);
}

bool manager::handle_eq_error(rdma_cm_event* err) {
    // there is one type of non-fatal EQ error:
    // Connections can fail at startup because node CMs come up out of order. 
    // If a host is missing at first, we retry the connection after a delay.
    if (err->event == RDMA_CM_EVENT_REJECTED) {
        rdma_cm_id* ep = err->id;
        lf_peer* peer = peers->peer_from_ep(ep); 
        assert(peer);
        peer->fail_notify(); 
        events->push_work(manager_defer_reconn, (void*) peer);
        return true;
    } else {
        return false;
    }
}

void manager::cq_loop() {
    while (!poll_exit.load()) {
        ibv_wc* wc;
        size_t nc = events->dequeue_comps(&wc);
        if (nc) {
            assert(wc);
            handle_cq(wc, nc);
        }
    }
}

void manager::eq_loop() {
    unsigned i = 0;
    while (!poll_exit.load()) {
        rdma_cm_event* ev = events->dequeue_event();
        if (ev) {
            events->push_work(&manager_do_eq_work, (void*) ev);
        }

        if (++i == DEFERRED_WORK_CHECK_FREQ) {
            events->try_deferred_work();
            i = 0;
        }
    }
}

void manager::work_loop() {
    while ( events->pop_work((void*) this) ) ;
}

// Called after a channel is constructed
void manager::chan_join (channel* chan) 
{
    node_set joinees = channels->chan_register(chan);
    
    // count the recipients
    size_t num_recip = joinees.count();

    lf_msg* mvec = (lf_msg*) alloca(sizeof(lf_msg) * num_recip);
    msg_pool->alloc_mmsg(mvec, num_recip);

    // send the joins
    size_t i = 0;
    for (auto it = joinees.begin(); it != joinees.end(); ++it, ++i) {
        assert(i < num_recip);

        lf_peer* recip = peers->get_peer(*it);
        channels->prep_join(chan, recip, mvec[i], chan->join_arg); 
        mvec[i].send_to(recip, events);
    }
}

void manager::chan_connect(uint32_t node_id, channel* chan,
        const std::vector<mr_request>& join_mrs)
{ 
    lf_msg conn_msg = msg_pool->alloc_msg();
    channels->prep_connect(chan, node_id, join_mrs, 
                             conn_msg, chan->conn_arg);
    // TODO: there's probably some way to avoid this lookup
    lf_peer* remote = peers->get_peer(node_id);
    conn_msg.send_to(remote, events);
}

// TODO: get this from the info file
// mlx5_2 for c6525-25g, mlx5_3 for xl170
static const char* DEFAULT_DEVICE = "mlx5_2";
// qib0 has interface name "ibp1s0" (use as argument to cloudlab_sync)
//static const char* DEFAULT_DEVICE = "qib0";

manager::manager(const std::map<uint32_t, std::string>& hosts, uint32_t m_id)
        : my_id(m_id)
{
    dev = lf_device(DEFAULT_DEVICE);
    
    // initialize event queues, channel registry, message pool
    events = new lf_events(dev);
    msg_pool = new lf_msgpool(dev);
    channels = new registry;
    completions = new PollingData;

    // launch threads 
    cq_thread = new std::thread(loco_cq_thread, this);
    eq_thread = new std::thread(loco_eq_thread, this);
    while (worker_threads.size() < WORKER_THREAD_COUNT) {
        worker_threads.emplace_back(loco_worker_thread, this, worker_threads.size());
    }

    // connect to the network
    peers = new lf_network(dev, *events, my_id);
    peers->init(msg_pool, hosts);
}

memory_region* manager::mr_alloc(std::string_view name, uint32_t flags,
        size_t len, size_t aln) 
{
    return channels->new_local_mr(name, flags, len, aln, dev);
}

node_set manager::all_peers () const {
    return peers->get_known_peers();
}

void rdma_op::post(const wrid_set& wrids, bool fenced, size_t iwrid) const {
    auto w_it = wrids.begin();
    while (iwrid) {
        ++w_it;
        --iwrid;
    }
    ibv_send_wr wrs[2]; // one for main op, one for possible fence
    wrs[0].sg_list = (ibv_sge*) alloca(num_sge * sizeof(ibv_sge));
    // the fence wr does not have sges
    for (size_t r = 0; r < rmrs.size(); ++r, ++w_it) {
        assert(w_it != wrids.end());
        uint64_t wrid = *w_it;
        memory_region* dest = rmrs[r].first;
        dest->fill_wr(&wrs[0], *this, wrid, rmrs[r].second);
        if (fenced) {
            dest->fill_zlr_wr(&wrs[1], wrid);
            // if the operation is fenced, move the completion to the fence
            wrs[1].send_flags = IBV_SEND_SIGNALED;
            wrs[0].next = &wrs[1];
        } else {
            wrs[0].send_flags = IBV_SEND_SIGNALED;
        }
        dest->get_remote()->post_rdma(&wrs[0], !fenced && op_needs_fence());
    }
}

template<>
mem_ref<void> rdma_op::get_owned_ref(manager& cm, size_t idx) {
    if (idx >= num_sge) {
        throw std::runtime_error("Requested ref out of range");
    }
    if (!sge_owned[idx]) {
        throw std::runtime_error(
            "This rdma_op does not own this ref, so cannot transfer ownership");
    }
    sge_owned[idx] = false;
    return mem_ref<void>(cm, sges[idx]);
}

void rdma_op::free_owned_refs(manager& cm) {
    for (size_t i = 0; i < num_sge; ++i) {
        if (sge_owned[i]) {
            // the memory is freed when this ref goes out of scope
            mem_ref<void> dref = get_owned_ref<void>(cm, i);
        }
    }
}

wrid_set manager::post_rdma(const rdma_op& op, bool fenced) { 
    wrid_set wrids = completions->alloc_wrids(op.rcount());
    op.post(wrids, fenced);

    return wrids;
}

wrid_set manager::post_rdma_multi(const rdma_op* ops, size_t num_ops) {
    size_t count = 0;
    for (size_t i = 0; i < num_ops; ++i) {
        count += ops[i].rcount();
    }
    wrid_set wrids = completions->alloc_wrids(count);

    size_t wrid_pos = 0;
    for (size_t i = 0; i < num_ops; ++i) {
        ops[i].post(wrids, false, wrid_pos);
        wrid_pos += ops[i].rcount();
    }

    return wrids;
}

void manager::wait_for_ready () {
    channels->wait_for_ready();
}

void manager::attach_wrids(ack_key& key, const wrid_set& wrids) {
    completions->attach_wrids(&key, wrids);
}

void ack_key::operator+= (wrid_set wrids) {
    if (!wrids.empty()) {
        cm->attach_wrids(*this, wrids);
    }
}

wrid_set manager::fence(node_set nodes) {
    DPRINTF("manager: Initiating fence()"); 
    size_t wrid_count = peers->fence_all_th(nodes);
    if (wrid_count) {
        wrid_set wrids = completions->alloc_wrids(wrid_count);
        peers->fence_all_bh(nodes, wrids);
        DPRINTF("manager: Posted %lu fence operations", wrid_count);
        return wrids;
    } else {
        DPRINTF("manager: No qps needed fence");
        return wrid_set();
    }
}

manager::~manager() noexcept(false) {
    peers->disconnect(msg_pool);
    // TODO: merge all into notify_exit()
    poll_exit.store(true);
    cq_thread->join();
    eq_thread->join();

	// we re-signal the workers after a timeout, 
	// in case they missed the first signal
	bool all_threads_joined = true;
    static constexpr timespec JOIN_WAIT = {0, 10000000}; // 10 ms
    do {
        events->notify_exit();
        timespec until = clock_now() + JOIN_WAIT;
        sleep_until(until);
        
        all_threads_joined = true;
        for (size_t i = 0; i < WORKER_THREAD_COUNT; ++i) {
            assert(i < worker_threads.size());
            if (worker_exit[i].load() && worker_threads[i].joinable()) {
                worker_threads[i].join();
            } else {
                all_threads_joined = false;
            }
        }
    } while (!all_threads_joined);

    // TODO: convert away from throwing dtors
    // this class will keep its throwing dtor for convenience,
    // but we may as well follow good design with sub objects
    delete peers;
    delete events;
    delete msg_pool;
    delete channels;
    delete completions;

    dev.release();
}

} // namespace loco
