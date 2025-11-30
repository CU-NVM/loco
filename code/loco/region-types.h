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

#include <set>
#include <atomic>
#include <assert.h>
#include <algorithm>
#include "channels.h"

namespace loco {


// A shared_region is a shared memory region which
// is approximately replicated across all subscribing nodes.
// Participating nodes can write to its buffer then push/pull
// their changes to/from some/all subscribers.  Changes will
// arrive at the same offset on all receiving nodes.
class shared_region : public channel{

    memory_region* local_mr = NULL;
    // memory region alloc is always 64B aligned, 
    // but regions can have any nominal_size
    size_t nominal_size;

    std::map<uint32_t,memory_region*> remote_copies;
    std::string mr_name;
    node_set last_recip;
    size_t last_size = 0;
    size_t last_off = 0;

protected:
    void on_connect(uint32_t node_id, const std::vector<memory_region*>& conn_mrs,
            std::string_view arg) override 
    {
        assert(arg.empty());
        assert(conn_mrs.size() == 1);
        memory_region* mr = conn_mrs.front();
        assert(mr!=NULL);
        if (mr->get_size() != local_mr->get_size()) {
            throw std::runtime_error("Remote shared region has a different size!");
        }
        remote_copies[node_id]=mr;
        //std::cout<<name<<": connecting to "<<node_id<<std::endl;
    }

private:

    inline wrid_set do_rdma_ops(ibv_wr_opcode opcode, std::optional<node_set> node_ids,
        size_t size, size_t off, bool fence) 
    {
        // only rewrite op parameters if they have changed.
        /*if (last_off != off || last_size != size ||
                ( (node_ids) ? (*node_ids == last_recip) : ( !last_recip.empty() )))
        {*/
            rdma_op the_op;
            for (auto it = remote_copies.begin(); it != remote_copies.end(); ++it) {
                if (node_ids && !node_ids->contains(it->first)) continue;
                the_op.add_remote(it->second, off);
            }
            mem_ref<void> lbuf (local_mr, off, size);
            the_op.add_local(&lbuf);
            the_op.set_opcode(opcode);
        /*
            last_off = off;
            last_size = size;
            last_recip = (node_ids) ? *node_ids : node_set();
        }*/

        return mgr().post_rdma(the_op, fence);
    }

    inline wrid_set do_rdma_op(ibv_wr_opcode opcode, uint32_t node_id, 
        size_t size, size_t off, bool fence) 
    {
        node_set single;
        single.insert(node_id);
        return do_rdma_ops(opcode, std::make_optional(single), size, off, fence);
    }

public:

    /* ----- CTOR / DTOR / UTILITY ----- */

    shared_region(channel* parent, std::string name, size_t sz,
        manager& manager, expect_info exp = channel::expect_none()) :
     channel(parent,name,manager,exp), nominal_size(sz), mr_name(get_name())
     {
        local_mr = mgr().mr_alloc(mr_name, 0, sz);
        channel::request_remote_mr(mr_name, 0);
        channel::join();
    }
    
    shared_region(channel* parent, size_t sz, manager& manager) :
        shared_region(parent, "smr", sz, manager) {}

    shared_region(std::string name, size_t sz, manager& manager) :
        shared_region(NULL, name, sz, manager) {}
    

    // Returns a pointer to the shared buffer.
    // Writes to this buffer can be pushed to other
    // subscribers using push()/push_broadcast().
    inline char* buffer(){return (char*) local_mr->get_vaddr();}

    inline const char* buffer() const {return (const char*) local_mr->get_vaddr();}

    // Returns the user-visible size of the buffer.
    inline size_t size() const {return nominal_size;}


    /* ----- PUSH OPERATIONS ----- */
    // Push local changes to the buffer to a single subscriber at a specific offset
    inline virtual wrid_set push(uint32_t node_id, 
        size_t size, size_t offset, bool fence=false)
    {
        return do_rdma_op(IBV_WR_RDMA_WRITE, node_id, size, offset, false);
    }

    inline virtual wrid_set push(uint32_t node_id)
    {
        return shared_region::push(node_id, nominal_size, 0);
    }

    inline virtual wrid_set push_fenced(uint32_t node_id)
    {
        return shared_region::push(node_id, nominal_size, 0, true);
    }

    // Push local changes to the buffer to all
    // subscribers.
    inline virtual wrid_set push_broadcast(size_t size, size_t off, 
        bool fence=false)
    {
        return do_rdma_ops(IBV_WR_RDMA_WRITE, std::nullopt, size, off, fence);
    }
    inline virtual wrid_set push_broadcast_fence() {
        return do_rdma_ops(IBV_WR_RDMA_WRITE, std::nullopt, nominal_size, 0, true);
    }
    inline virtual wrid_set push_broadcast() {
        return shared_region::push_broadcast(nominal_size, 0);
    }

    inline virtual wrid_set push_to(node_set recipients, size_t size, size_t off)
    {
        return do_rdma_ops(IBV_WR_RDMA_WRITE, std::make_optional(recipients), size, off, false);
    }

    inline virtual wrid_set push_to_not(const node_set& unrecipients,
            size_t size, size_t off)
    {
        node_set recipients;
        for(auto it : remote_copies) {
            if (!unrecipients.contains(it.first)) {
                recipients.insert(it.first);
            }
        }
        if (recipients.empty()) { // push-to-not with only 2 nodes
            return wrid_set();
        } else return shared_region::push_to(recipients, size, off);
    }

    template <class T>
    inline wrid_set push_external(mem_ref<T>& lmem, size_t off,
        std::optional<node_set> recipients = std::nullopt, bool fence = false)
    {
        rdma_op the_op;
        for (auto it = remote_copies.begin(); it != remote_copies.end(); ++it) {
            if (recipients && !recipients->contains(it->first)) continue;
            the_op.add_remote(it->second, off);
        }
        the_op.add_local(&lmem);
        the_op.set_opcode(IBV_WR_RDMA_WRITE);

        return mgr().post_rdma(the_op, fence);
    }

    // optimized version of push_external for a single peer
    template <class T>
    inline wrid_set push_external(mem_ref<T>& lmem, size_t off,
        uint32_t peer, bool fence = false)
    {
        rdma_op the_op;

        the_op.add_local(&lmem);
        the_op.add_remote(remote_copies.at(peer), off);
        the_op.set_opcode(IBV_WR_RDMA_WRITE);

        return mgr().post_rdma(the_op, fence);
    }

    /* ----- PULL OPERATIONS ----- */
    // pull remote version of the buffer from a single subscriber, at a specific offset
    inline virtual wrid_set pull(uint32_t node_id, size_t size, size_t off)
    {
        return do_rdma_op(IBV_WR_RDMA_READ, node_id, size, off, false);
    }

    // pull remote version of the buffer from a single subscriber
    inline virtual wrid_set pull(uint32_t node_id) {
        return shared_region::pull(node_id, nominal_size, 0);
    }

    template <class T>
    inline wrid_set pull_external(mem_ref<T>& lmem, size_t off,
        uint32_t peer)
    {
        rdma_op the_op;

        the_op.add_local(&lmem);
        the_op.add_remote(remote_copies.at(peer), off);
        the_op.set_opcode(IBV_WR_RDMA_READ);

        return mgr().post_rdma(the_op, false);
    }
    
    ~shared_region () noexcept(false) override {
        delete local_mr;
        for (auto it = remote_copies.begin(); it != remote_copies.end(); ++it) {
            delete it->second;
        }
    }
};

// A shared_region that only allows one node to push, and only allows others to pull
// In other words, one authoritative copy and a bunch of cached ones.
class owned_region : public shared_region {
    uint32_t owner;

public:
    inline void check_is_owner (bool is_me) {
        if ((my_id == owner) != is_me) {
            if (is_me) { 
                throw std::runtime_error("Non-owner cannot push/write on owned region " +
                     get_name());
            } else {
                throw std::runtime_error("Owner cannot pull on owned region " +
                     get_name());
            }
         }
    }

    owned_region(channel* parent, std::string name, size_t sz, uint32_t oid,
        manager& manager) : shared_region(parent,name,sz,manager), owner(oid) 
    {}
    owned_region(channel* parent, size_t sz, uint32_t oid, manager& manager) :
        owned_region(parent, "omr", sz, oid, manager) {}
    owned_region(std::string name, size_t sz, uint32_t oid, manager& manager) :
        owned_region(NULL, name, sz, oid, manager) {}
    

    uint32_t get_owner() const {
        return owner;
    }

    // Push local changes to the buffer to all
    // subscribers.
    inline wrid_set push_broadcast(size_t size, size_t off, 
        bool fence=false) override
    {
        check_is_owner(true);
        return shared_region::push_broadcast(size, off, fence);
    }

    inline wrid_set push_broadcast() override {
        check_is_owner(true);
        return shared_region::push_broadcast();
    }
    inline wrid_set push_broadcast_fence() override {
        check_is_owner(true);
        return shared_region::push_broadcast();
    }

    inline wrid_set push(uint32_t node_id, size_t size, size_t off,
        bool fence=false) override
    {
        check_is_owner(true);
        return shared_region::push(node_id, size, off, fence);
    }

    inline wrid_set push(uint32_t node_id) override {
        check_is_owner(true);
        return shared_region::push(node_id);
    }

    inline wrid_set push_to(node_set recipients, 
        size_t size, size_t off) override 
    {
        check_is_owner(true);
        return shared_region::push_to(recipients, size, off);
    }

    inline wrid_set push_to_not(const node_set& unrecipients, 
        size_t size, size_t off) override 
    {
        check_is_owner(true);
        return shared_region::push_to_not(unrecipients, size, off);
    }

    inline wrid_set pull(size_t size, size_t off)
    {
        check_is_owner(false);
        return shared_region::pull(owner, size, off);
    }

    inline wrid_set pull() {
        check_is_owner(false);
        return shared_region::pull(owner);
    }

};

} // namespace loco
