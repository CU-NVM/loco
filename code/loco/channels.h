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

#pragma once

#include <stdint.h>
#include <assert.h>
#include <cstdlib>
#include <iostream>
#include <map>
#include <vector>
#include <string>
#include <cstring>
#include <climits>
#include <variant>

#include "ack_key.h"
#include "poll_utils.h"
#include "lf.h"

#define CACHE_LINE_SIZE 64
#define RDMA_ATOMIC_WRITE_SIZE CACHE_LINE_SIZE

namespace loco {
using std::to_string;
class rdma_op;

class memory_region {
    friend rdma_op;
public:
    static constexpr uint32_t MR_FLAG_EXTENSIBLE = 0x1;
    static constexpr uint32_t MR_FLAG_STUB = 0x2;
    static constexpr uint32_t MR_FLAG_DEVMEM = 0x4;
private:
    static constexpr uint32_t MR_FLAG_MASK = 
        (MR_FLAG_EXTENSIBLE | MR_FLAG_STUB | MR_FLAG_DEVMEM);

    uint32_t _flags;
    mutable lf_peer* remote;
    uint32_t lkey;
    uint32_t rkey;
    void* vaddr;
    size_t len;
    bool loopback = false;
     
    static constexpr size_t DEFAULT_MR_ALN = 64; // cache line
    static constexpr size_t DM_FILL_CHUNK = 8;
public:
    const std::string name;

    // allocate and construct a local memory region
    memory_region(lf_device& dev, std::string_view n, uint32_t f,
            size_t z, size_t aln = DEFAULT_MR_ALN) :
        _flags(f), remote(NULL), len(z), name(n)
    {
        if (_flags & ~MR_FLAG_MASK) {
            throw std::runtime_error("Invalid MR flag");
        }
        if (len < aln) len = aln;
        
        if (_flags & MR_FLAG_DEVMEM) {
#ifdef LOCO_DEVMEM
            vaddr = (void*) dev.alloc_devmem(len, aln, lkey, rkey);
#else
            throw std::runtime_error("Device memory support not enabled!");
#endif
        } else {
            vaddr = dev.alloc_mrmem(len, aln, lkey, rkey);
            memset(vaddr, 0, len);
        }
    }

    // construct a remote memory region
    memory_region(lf_peer* rem, std::string_view n, uint32_t f,
            size_t z, uint64_t rk, uintptr_t va) :
        _flags(f), remote(rem), lkey(0), rkey(rk),
        vaddr((void*) va), len(z), name(n)
    {
        if (_flags & ~MR_FLAG_MASK) {
            throw std::runtime_error("Invalid MR flag");
        }
        rem->try_set_fence_mr(rk, va);
    }

    void enable_loopback(manager& cm);

#ifdef LOCO_DEVMEM
    void fill_dm (ibv_dm* dm, uint64_t v) {
        if (!(_flags & MR_FLAG_DEVMEM)) {
            throw std::runtime_error("Can only call fill_dm on device memory");
        }

        std::array<uint64_t, DM_FILL_CHUNK> fill_block;
        fill_block.fill(v);

        size_t chunk_len = DM_FILL_CHUNK * sizeof(uint64_t);
        size_t fill_end = len % chunk_len;
        size_t loop_fills = len / chunk_len;

        uint64_t fill_off = (uint64_t) vaddr;
        for (size_t i = 0; i < loop_fills; ++i) {
            int s = ibv_memcpy_to_dm(dm, fill_off, (void*) fill_block.data(), chunk_len);
            if (s != 0) {
                throw sys_error(s, "Error filling device memory");
            }
            fill_off += chunk_len;
        }

        if (fill_end) {
            int s = ibv_memcpy_to_dm(dm, fill_off, (void*) fill_block.data(), fill_end);
            if (s != 0) {
                throw sys_error(s, "Error filling device memory");
            }
            fill_off += fill_end;
        }
        assert(fill_off == ((uint64_t) vaddr + len));
    }
#endif

    void fill_wr (ibv_send_wr* wr, const rdma_op& op, 
            uint64_t wrid, uint64_t remote_off) const; 

    void fill_zlr_wr (ibv_send_wr* wr, uint64_t wrid) const { 
        if (!remote) {
            throw std::runtime_error("Must call enable_loopback to post ops to local MRs");
        }

        wr->wr_id = wrid;
        wr->next = NULL;
        wr->num_sge = 0;
        wr->opcode = IBV_WR_RDMA_READ;
        wr->send_flags = 0;
        wr->wr.rdma.remote_addr = (uint64_t) vaddr;
        wr->wr.rdma.rkey = rkey;
    }

    size_t get_size() const {
        return len;
    }        

    uint32_t get_flags() const {
        return _flags;
    }

    uint32_t get_rkey() const {
        return rkey;
    }

    uint32_t get_lkey() const {
        return lkey;
    }

    // The 'internal' arg should be true only where 
    // the caller does not expect a real virtual address
    // (e.g. channel setup)
    void* get_vaddr(bool internal = false) const {
        if (!internal && (_flags & MR_FLAG_DEVMEM)) {
            throw std::runtime_error("Cannot get address of device memory!");
        }
        return vaddr;
    }

    lf_peer* get_remote() const {
        return remote;
    }
};

class channel;

// Object representing a requested MR not yet constructed locally
struct mr_request {
    std::string name;
    uint64_t flags;
    node_set requestors;

    mr_request(std::string_view nv, uint64_t f): name(nv), flags(f) {}

    bool operator== (const mr_request& oth) const {
        return (name == oth.name) && (flags == oth.flags);
    }
};

// Object which holds join requests to a local channel which cannot yet be
// completed, because either:
// a) the channel has not yet been constructed, or
// b) the channel's children have not yet joined some nodes
struct channel_request {
    std::map<uint32_t, std::string> join_args;
    std::vector<mr_request> join_mrs;
    uint64_t flags; 

    // add a new node to the request. if it is the first, it also
    // defines the common set of join MRs
    void append(uint32_t id, std::string_view arg,
            const std::vector<mr_request>& j_mrs, uint64_t fl) 
    {
        join_args[id] = arg;
        if (join_mrs.empty()) {
            for (const auto& mrq : j_mrs) {
                join_mrs.push_back(mrq);
            }
            flags = fl;
        } else {
            if (j_mrs.size() != join_mrs.size()) {
                throw std::runtime_error("MR list size mismatch when adding new request!");
            }
            if (flags != fl) {
                throw std::runtime_error("Flags mismatch when adding new request!");
            }

            auto eq_res = std::mismatch(join_mrs.begin(), join_mrs.end(),
                    j_mrs.begin(), j_mrs.end());
            if (eq_res.first != join_mrs.end()) {
                throw std::runtime_error("MR list mismatch when adding new request!");
            }

            for (mr_request& req : join_mrs) {
                req.requestors.insert(id);
            }
        }
    }
    
    // deliver the contained requests to this channel
    void satisfy(channel* chan); 
};

struct join_mr_info {
    std::string name;
    node_set providers;
    uint32_t flags;

    join_mr_info (const std::string& n, node_set prov, uint32_t fl) :
        name(n), providers(prov), flags(fl) {}
};

// A "channel" is a RDMA network primitive that is shared among
// a group of nodes and has shared space allocated on some/all of them.
// The channel name is unique and used as a "subscription" model.  Nodes
// that use the same channel should use the same name.
class manager;
class registry;
class channel {
    // TODO: unfriend manager
    friend manager;
    friend registry;
    friend channel_request;
    
public:
    static constexpr uint32_t CHANNEL_FLAG_LIVEJOIN = 0x1;
private:
    static constexpr uint32_t XFLAG_MASK = CHANNEL_FLAG_LIVEJOIN;
    static constexpr uint32_t CHANNEL_IFLAG_LIVE = 0x80000000;
    static constexpr uint32_t IFLAG_MASK = CHANNEL_IFLAG_LIVE;

    std::atomic<bool> ready_flag = false;

    uint32_t flags = 0;
    channel* parent;
    const std::string name;

	manager* cm;
    std::vector<channel*> children;

public:
    // define what "ready" means for this channel.
    // monostate -> no condition (ready on construction)
    // uint -> number of connectors
    // node_set -> specific set of connectors, empty means all peers
    // void* -> inherit from parent (parent condition must be true, and your connected peers must match)
        // since expectations are now always evaluated top-down,
        // the value of the pointer is unused (parent status is passed directly)
    // default is inherit, or no condition if no parent
    // change by passing in a different expect_info at construction
    using expect_info = std::variant<std::monostate, uint64_t, node_set, void*>;
    enum expect_type : unsigned { CHAN_EXPECT_NONE=0, CHAN_EXPECT_PEER_COUNT=1, 
        CHAN_EXPECT_PEER_SET=2, CHAN_EXPECT_INHERITED = 3};

private:
    /* TODO: a lot of this state is only relevant to channel setup,
     * and could be discarded afterwards. */

    const expect_info expected;

    // peers which have sent us a join request (and we responded with a connect)
    node_set joined;
    // peers which have sent us a connect request (after we sent them a join)
    node_set connected;

#ifdef LOCO_CHECK_MSGS
    node_set join_sent;
    node_set conn_sent;
public:
    void set_join_sent(uint32_t id) {
        c_lock();
        if (join_sent.contains(id)) {
            throw std::runtime_error("Sending duplicate join!");
        }
        join_sent.insert(id);
        c_unlock();
    }

    void set_conn_sent(uint32_t id) {
        c_lock();
        if (conn_sent.contains(id)) {
            throw std::runtime_error("Sending duplicate conn!");
        }
        conn_sent.insert(id);
        c_unlock();
    }
private:
#endif

    std::vector<join_mr_info> join_mrs;

    bool check_ready_status (bool parent_status); 

    // if our status changes, we need to walk up the hierarchy
    // and recalculate the status tree from the top. This
    // will call check_ready_status on every child of the root
    // ancestor, including us.
    bool parent_status_update () {
        bool ret;
        if (parent) {
            ret = parent->parent_status_update();
        } else {
            ret = check_ready_status(false);
        }
        return ret;
    }


    /*
     * Locking for channels can get complicated, due to the many locks
     * that must be acquired. We require channel locking to start with the 
     * "root ancestor" (ancestor with no parent) and proceed down the hierarchy
     * to the channel of interest in a two-phase manner. Recursive locking allows
     * the use of the same locking code for all cases of join_request_to and
     * connect_to.
     * 
     * Since all this is rather heavyweight, channels should be designed
     * to avoid locking on the RDMA path, or use separate locks to protect
     * derived class members (although watch for deadlock there as well,
     * if they're held in on_join_request/on_connect) 
     */
    mutable std::recursive_mutex _chan_lock;

    void recurse_up_lock () const {
        if (parent) parent->recurse_up_lock();
        _chan_lock.lock();
    }

    void recurse_up_unlock () const {
        _chan_lock.unlock();
        if (parent) parent->recurse_up_unlock();
    }

protected:
    std::string conn_arg;
    std::string join_arg;

    void c_lock() const { recurse_up_lock(); }
    void c_unlock() const { recurse_up_unlock(); }

    void add_child (channel* c) {
        assert(c->parent == this);
        children.push_back(c);
    }

    void join (); 

    // tell the channel to refuse further joins, unless the livejoin flag is set
    void set_live () {
        c_lock();
        flags |= CHANNEL_IFLAG_LIVE;
        c_unlock();
    }

    // request an MR only from specific remotes
    void request_remote_mr(std::string name, node_set prov, uint32_t flags) {
        if (prov.empty()) {
            throw std::runtime_error("Cannot specify empty provider set for MR!");
        }
        join_mrs.emplace_back(name, prov, flags);
    }
    
    // request an MR from all remotes
    void request_remote_mr(std::string name, uint32_t flags) {
        node_set prov;
        join_mrs.emplace_back(name, prov, flags);
    }

	// Called when a remote node has a local copy of this channel and
	// is interested in joining the channel. The intent is that
	// if local channels or memory regions need to be allocated for the remote node,
	// we can do so here (including allocating additional subchannels).
	// Subchannels or memory_regions allocated later may not be communicated 
	// to the remote node.
	// This method may be called multiple times due to reconnections, so
	// the effect should be idempotent.
    virtual void on_join_request (uint32_t node_id, std::string_view args) {}

	void join_request_to(uint32_t node_id, std::string_view args,
            const std::vector<mr_request>& j_mrs, channel* lock_limit = NULL); 

	// Called when a remote node has finished connecting and is subscribed
	// to this channel. The intent is that we can now find remote memory
	// regions that we can use for future usage.
	// This method may be called multiple times due to reconnections, so
	// the effect should be idempotent.
    virtual void on_connect(uint32_t node_id, const std::vector<memory_region*>& conn_mrs,
        std::string_view args) {}

	void connect_to(uint32_t node_id,
        const std::vector<memory_region*>& conn_mrs, std::string_view args,
        channel* lock_limit = NULL)
    {
        c_lock();

        assert(!connected.contains(node_id));

	    on_connect(node_id, conn_mrs, args);
        
        connected.insert(node_id);

        c_unlock();

        parent_status_update();
	}
        
protected:
    static std::string make_channel_name(channel* parent, const std::string this_name) {
        if (this_name.empty())
            throw std::runtime_error("Cannot have a zero-length channel name!");
        if (parent) 
            return parent->name + "/" + this_name;
        else
            return "/" + this_name;
    }

    std::string args;
    const uint32_t my_id;

public:
	manager& mgr () {
		return *cm;
	}

    static expect_info expect_none () {
        return expect_info();
    }

    /* Helpers to construct expect_info objects to pass to channel ctor */
    // Because variant constructor can't take an index!
    static expect_info expect_num(size_t exp_count) {
        expect_info ret;
        ret.emplace<CHAN_EXPECT_PEER_COUNT>(exp_count);
        return ret;
    }

    static expect_info expect_all () {
        expect_info ret;
        ret.emplace<CHAN_EXPECT_PEER_SET>();
        return ret;
    }

    static expect_info expect_peers(node_set peers) {
        if (peers.empty()) {
            throw std::runtime_error("Expected peer set empty!");
        }
        expect_info ret;
        ret.emplace<CHAN_EXPECT_PEER_SET>(peers);
        return ret;
    }

    static expect_info expect_map_peers(uint32_t my_id,
                                          const std::map<uint32_t, std::string>& hosts)
    {
        node_set peers;
        for (const auto& kv : hosts) {
            if (kv.first == my_id) continue;
            peers.insert(kv.first);
        }

        expect_info ret;
        ret.emplace<CHAN_EXPECT_PEER_SET>(peers);
        return ret;
    }
           
    // get your expectations from another channel (typically your parent...)
    static expect_info expect_inherit (channel* p) {
        expect_info ret;
        ret.emplace<CHAN_EXPECT_INHERITED>((void*) p);
        return ret;
    }

	channel(channel* parent, std::string comp_name, manager& manager, expect_info exp); 
    
    // By default, inherit expectations from the parent,
    // or have no expectations for parentless
	channel(channel* parent, std::string comp_name, manager& manager) :
        channel(parent, comp_name, manager,
            (parent) ? expect_inherit(parent) : expect_info())
    {}


    const std::string& get_name() const {
        return name;
    }

    virtual ~channel() noexcept(false);
};

} // namespace loco
