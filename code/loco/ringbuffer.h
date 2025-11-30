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

#include <immintrin.h>

namespace loco {

class ringbuffer : public channel{
    // guard
    typedef uint32_t guard_t;
    const static guard_t NOGUARD = 0;
    inline guard_t unique_guard(guard_t g1, guard_t g2){
        guard_t g = g1 + 1;
        if(g == g2){g++;}
        if(g == NOGUARD){g++;}
        assert((g != g1) && (g != g2) && (g != NOGUARD));
        return g;
    }
    inline guard_t unique_guard(guard_t g1){
        guard_t g = g1 + 1;
        if(g == NOGUARD){g++;}
        assert(g != g1 && g != NOGUARD);
        return g;
    }
    std::mutex lock;

public:
    const static size_t SLOT_DATA_SZ = RDMA_ATOMIC_WRITE_SIZE;
    typedef std::pair<void*, size_t> rb_sge;

private:
    const static size_t HEADER_SZ = sizeof(guard_t) + sizeof(uint64_t) + sizeof(int32_t);
    const static size_t INLINE_DATA_SZ = SLOT_DATA_SZ - HEADER_SZ;

    const static size_t FOOTER_SZ = sizeof(guard_t) + sizeof(uint32_t);
    const static size_t INLINE_FOOTER_DATA_SZ = SLOT_DATA_SZ - FOOTER_SZ; 

    static_assert(HEADER_SZ < SLOT_DATA_SZ, "Must be able to fit message size and guard in single ring buffer slot");
    static_assert(FOOTER_SZ < SLOT_DATA_SZ, "Must be able to fit hash and guard in single ring buffer slot");
    static_assert(!(INLINE_DATA_SZ % 8) && !(INLINE_FOOTER_DATA_SZ % 8),
            "Inline data fields must be 8-byte aligned!");

    struct bufferslot{
        union{ 
            char data[SLOT_DATA_SZ]; //64
            struct{ //head slot
                int32_t size; //4
                guard_t guard; //4
                uint64_t index; //8
                char inline_data[INLINE_DATA_SZ]; //48
            };
            struct{//tail slot
                char tail_inline_data[INLINE_FOOTER_DATA_SZ]; //56
                uint32_t hash; //4
                guard_t tail_guard; //4
            };
        };
    };

    static_assert(sizeof(bufferslot)==RDMA_ATOMIC_WRITE_SIZE, "SST fields must align to RDMA atomic write size");

    owned_region* region = NULL;
    bufferslot* ring = NULL;

    sst_var<uint64_t> acks; // array of acks

    size_t NUM_SLOTS = 0;
    uint32_t sender;

    uint64_t tail = 0; //read from the tail
    uint64_t old_tail = 0;
    // the head value is accessed concurrently to determine when messages have been acked
    std::atomic<uint64_t> head = 0; // write to the head
    uint64_t reading_head = 0;
    uint64_t freeing_head = 0;
    bool senderIsReceiver;

    inline int32_t calc_bytes(std::vector<std::pair<void*, size_t>>& payloads){
        int32_t ans = 0;
        for(size_t i = 0; i<payloads.size(); i++){
            ans+=payloads[i].second;
        }
        return ans;
    }

    inline int32_t calc_slots(int32_t num_bytes){
        int32_t total_bytes = num_bytes + HEADER_SZ + FOOTER_SZ;
        int32_t num_slots = total_bytes / SLOT_DATA_SZ;
        if (total_bytes % SLOT_DATA_SZ) ++num_slots;
        if (num_slots < 2) num_slots = 2; // must always have a header and footer slot
        return num_slots;
    }

    inline void hash(void* v, int32_t size, unsigned& hash_out){
       unsigned* u = (unsigned*) v;
       hash_out = 0;
       while (size >= 4) {
            hash_out = __builtin_ia32_crc32si(hash_out, *(u++));
            size -= 4;
       }
       unsigned short* us = (unsigned short*) u;
       if (size >= 2) {
            hash_out = __builtin_ia32_crc32hi(hash_out, *(us++));
            size -= 2;
       }
       unsigned char* uc = (unsigned char*) us;
       if (size >= 1) {
            hash_out = __builtin_ia32_crc32qi(hash_out, *(uc++));
            size -= 1;
       }
    }

    wrid_set push_dummy(int32_t num_slots){

        assert(num_slots > 0);

        // make sure there's room
        if((head + NUM_SLOTS) < (tail + num_slots)){return wrid_set();}

        uint64_t start_slot = tail % NUM_SLOTS;
        uint64_t last_slot = start_slot + num_slots - 1;
        assert(last_slot < NUM_SLOTS); // assert contiguous and no overflow

        // set dummy header
        guard_t guard = unique_guard(ring[start_slot].guard);
        ring[start_slot].size = num_slots * -1; // negative size indicates dummy range in slots
        ring[start_slot].index = tail; 
        assert(start_slot == tail % NUM_SLOTS);

        // increment slot
        tail += num_slots;

        // push dummy header
        wrid_set wrids = region->push_broadcast(sizeof(bufferslot),start_slot*sizeof(bufferslot));

        assert(head <= tail);
        assert((head + NUM_SLOTS) >= tail);
        return wrids;
    }

    // null recip argument means push to all
    wrid_set push_contiguous(std::optional<node_set> recip, int32_t num_slots,
            int32_t num_bytes, std::vector<rb_sge>& payloads)
    {
        uint64_t start_slot = tail % NUM_SLOTS;
        uint64_t last_slot = start_slot + num_slots - 1;
        assert(last_slot < NUM_SLOTS); // assert contiguous and no overflow
        
        // make sure there's room
        if((head + NUM_SLOTS) < (tail + num_slots)){return wrid_set();}

        // set header
        guard_t guard = unique_guard(ring[start_slot].guard, ring[last_slot].tail_guard);
        ring[start_slot].guard = guard;
        ring[start_slot].size = num_bytes;
        ring[start_slot].index = tail;

        // copy data
        char* data_ptr = ring[start_slot].inline_data;
        for(size_t i = 0; i < payloads.size(); i++){
            std::copy((char*)payloads[i].first, (char*)payloads[i].first + payloads[i].second, (char*)data_ptr);
            data_ptr+=payloads[i].second;
        }

        // set footer
        ring[last_slot].tail_guard = guard;
        hash(ring[start_slot].inline_data, num_bytes, ring[last_slot].hash);

        // increment slot
        old_tail = tail;
        tail += num_slots;
        assert((head + NUM_SLOTS) >= tail);

        // fence to ensure all data made it
        asm volatile("" ::: "memory");

        // push message to actual recipients
        assert(start_slot == old_tail % NUM_SLOTS);
        if(!recip) { // 
            DPRINTF("ringbuf: pushing a message in slots %zu:%zu", old_tail, tail-1);
            return region->push_broadcast(sizeof(bufferslot)*num_slots,
                                start_slot*sizeof(bufferslot));
        }

        wrid_set wrids = region->push_to(*recip, sizeof(bufferslot)*num_slots,
                                              start_slot*sizeof(bufferslot));

        // push dummy message to the rest
        int32_t dummy_size = num_slots * -1;
        ring[start_slot].size = dummy_size; 
        wrids |= region->push_to_not(*recip, sizeof(bufferslot), start_slot*sizeof(bufferslot));
        
        // if I receive, reset the size
        if(recip->contains(my_id) != 0) {
            ring[start_slot].size = num_bytes;
        }

        return wrids;
    }

    wrid_set push_tail(std::optional<node_set> recip, std::vector<rb_sge>& payloads,
            uint64_t* wait_slot)
    {    
        assert(my_id==sender);
        lock.lock();

        // fence to ensure all data made it
        asm volatile("" ::: "memory");

       int32_t num_bytes = calc_bytes(payloads);
       int32_t num_slots = calc_slots(num_bytes);

        // update head to most recent value
        uint64_t h = update_head_slot(); 
        assert(h <= tail);
        assert((h + NUM_SLOTS) >= tail);

        if(((tail % NUM_SLOTS) + num_slots) > NUM_SLOTS){
            if(!push_dummy(NUM_SLOTS - (tail % NUM_SLOTS))){
                lock.unlock();
                return wrid_set();
            } else { 
                assert((tail % NUM_SLOTS) == 0);
            }
        }
        wrid_set wrids = push_contiguous(recip, num_slots, num_bytes, payloads);

        if (wrids.empty()) {
            lock.unlock();
            return wrids;
        }
        assert((h + NUM_SLOTS) >= tail);
        assert(h <= tail);
        if (wait_slot) *wait_slot = tail-1; 
        lock.unlock();

        return wrids;
    }

    // this method should be the only writer to the head value
    uint64_t update_head_slot() {
        uint64_t h = UINT64_MAX;
        auto it = acks.cbegin();
        auto end = acks.cend();
        for(; it!=end; ++it){
            if(!senderIsReceiver){
                if(sender == it->first){continue;}
            }
            uint64_t cpy = it->second->load(); 
            if(cpy < h){h = cpy;}
        }
        uint64_t old_h = head.load(std::memory_order_acquire);
        if (h != old_h) {
            assert(h >= old_h);
            // comp_exchange is not necessary, because writers are serialized by the lock
            head.store(h, std::memory_order_release);
            DPRINTF("ringbuf %s: remote freed head %lu -> %lu", get_name().c_str(), old_h, h);
        }
        return h;
    }

    void free_helper(void* ptr){

        uint64_t start_slot = (freeing_head) % NUM_SLOTS;

        // unpack message header
       int32_t sz = ring[start_slot].size;
        if(sz < 0){
            // found a dummy, so process it and retry
            freeing_head+=(-1*sz);
            memset(&ring[start_slot], 0, sizeof(bufferslot)); // only the head slot was modified
			// TODO: don't use recursion (possible stack overflow on lots of messages)
            return free_helper(ptr); 
        }

        // update reading_head
        int32_t num_slots = calc_slots(sz);
        uint64_t end_slot = start_slot+(num_slots-1);
        freeing_head = freeing_head+num_slots;

        // verify freeing correct block
        assert(&ring[start_slot].inline_data[0] == ptr);
        // clear it
        memset(&ring[start_slot], 0, sizeof(bufferslot)*num_slots);
        DPRINTF("Freeing local slots %lu:%lu (%p)", freeing_head-num_slots, freeing_head, ptr);
    }

    bool _read_head(rb_sge& out, uint64_t* wait_slot, bool inline_sync){

        if (inline_sync) {
            // update writing head (for global acks)
            // we want this done regardless of whether there's anything to read
            update_head_slot();
        }

        // fence to ensure all data made it
        asm volatile("" ::: "memory");

        uint64_t start_slot = (reading_head) % NUM_SLOTS;

        // check for new message
        if(ring[start_slot].index != reading_head){
            out.first=NULL;
            out.second=0;
            return false;
        }

        // unpack message header
       int32_t sz = ring[start_slot].size;
        if(sz < 0){
            // found a dummy, so process it and retry
            reading_head += (-1*sz);
            return _read_head(out, wait_slot, false);
        }

        guard_t guard = ring[start_slot].guard;
        int32_t num_slots = calc_slots(sz);
        uint64_t end_slot = start_slot+num_slots-1;
        assert(end_slot < NUM_SLOTS); // assert contiguous

        // verify entire message has arrived using footer
        if(ring[end_slot].tail_guard != guard){
            out.first=NULL;
            out.second=0;
            return false;
        }

        uint32_t vhash;
        hash(ring[start_slot].inline_data, sz, vhash);
        if (vhash != ring[end_slot].hash) {
            out.first=NULL;
            out.second=0;
            return false;
        }   

        // update reading_head
        reading_head = reading_head + num_slots;

        // return pointer to memory region
        out.first = &ring[start_slot].inline_data[0];
        out.second = sz;

        // fence to ensure all data made it
        asm volatile("" ::: "memory");
        if (wait_slot) *wait_slot = reading_head-1;

        DPRINTF("ringbuf: dequeued msg in slots %lu:%lu (%p + %zu)",
            reading_head-num_slots, reading_head, out.first, out.second);
        return true;
    }

public:

    ringbuffer(channel* parent, std::string name, uint32_t sender, size_t num_slots,
            bool senderIsReceiver, manager& manager,
            channel::expect_info exp = expect_info()) : 
        channel(parent,name,manager, exp), 
        acks(this,"acks",manager, channel::expect_inherit(this)),
        NUM_SLOTS(num_slots),
        sender(sender), senderIsReceiver(senderIsReceiver)
    {
        region = new owned_region(this, "ring", NUM_SLOTS*sizeof(bufferslot),
                                    sender, manager);
        ring = (bufferslot*)region->buffer();
        ring[0].index=1;
        reading_head = head = tail=0;
        channel::join();
    }
    ringbuffer(channel* parent, uint32_t sender, size_t num_slots,
                    bool SisR, manager& cm) :
        ringbuffer(parent, "ring", sender, num_slots, SisR, cm) {}
    ringbuffer(std::string name, uint32_t sender, size_t num_slots,
                    bool SisR, manager& cm) :
        ringbuffer(NULL, name, sender, num_slots, SisR, cm) {}

    ~ringbuffer() noexcept(false) {
        delete region;
    }

    bool slot_freed(uint64_t slot) {
        /*if (lock.try_lock()) {
            update_head_slot();
            lock.unlock();
        }*/
        return (head.load(std::memory_order_acquire) >= slot);
    }

    /* Get updated acks from peers. Necessary to drive progress
        on threads waiting for a message to be acked (freed). */
    void sync() {
        if (lock.try_lock()) {
            update_head_slot();
            lock.unlock();
        }
    }

    inline wrid_set push_tail(void* ptr, size_t sz, uint64_t* wait_slot = NULL)
    {
        std::vector<rb_sge> mvec (1, std::make_pair(ptr, sz));
        return push_tail(std::nullopt, mvec, wait_slot);
    }
    
    inline wrid_set push_tail(std::vector<rb_sge>& payloads){
        return push_tail(std::nullopt, payloads, NULL);
    }
    
    inline wrid_set push_tail_to(uint32_t recipient, void* ptr, size_t sz){
        std::optional<node_set> recip (std::in_place);
        recip->insert(recipient);
        std::vector<rb_sge> mvec (1, std::make_pair(ptr, sz));
        return push_tail(recip, mvec, NULL);
    }
    inline wrid_set push_tail_to(node_set recipients, std::vector<rb_sge>& payloads){
        return push_tail(std::make_optional(recipients), payloads, NULL);
    }
    inline wrid_set push_tail_to(node_set recipients, void* ptr, size_t sz){
        std::vector<rb_sge> mvec (1, std::make_pair(ptr, sz));
        return push_tail(std::make_optional(recipients), mvec, NULL);
    }

    bool read_head(rb_sge& out, uint64_t* wait_slot = NULL, bool inline_sync = false){
        lock.lock();
        bool stat = _read_head(out, wait_slot, inline_sync);
        lock.unlock();
        return stat;
    }

    //Free
    void free(void* ptr){
        lock.lock();
        free_helper(ptr);
        acks.store_mine(freeing_head);
        acks.push(sender);
        lock.unlock();
    }
    void global_free(void* ptr) {
        lock.lock();
        free_helper(ptr);
        acks.store_mine(freeing_head);
        acks.push_broadcast();
        lock.unlock();
    }
    void free(std::vector<rb_sge>& messages){
        lock.lock();
        for(auto it : messages){
            free_helper(it.first);
        }
        acks.store_mine(freeing_head);
        acks.push(sender);
        lock.unlock();
    }
    void free(std::vector<void*>& messages){
        lock.lock();
        for(auto it : messages){
            free_helper(it);
        }
        acks.store_mine(freeing_head);
        acks.push(sender);
        lock.unlock();
    }
};

class ringbuffer_exchange : public channel{

    size_t num_slots;
    std::unordered_map<uint32_t, ringbuffer*> rings;
    bool senderIsReceiver;

public:
    inline ringbuffer_exchange(channel* parent, std::string name, size_t num_slots,
                bool senderIsReceiver, manager& cm, expect_info exp) :
        channel(parent, name, cm, exp),
        num_slots(num_slots),
        senderIsReceiver(senderIsReceiver) 
    {
        rings[my_id] = new ringbuffer(this,"ring" + to_string(my_id), 
                            my_id, num_slots, senderIsReceiver, mgr());
        channel::join();
    }
    ringbuffer_exchange(channel* parent, size_t ns, bool SisR,
                manager& cm, expect_info exp) :
        ringbuffer_exchange(parent, "rbx", ns, SisR, cm, exp) {}
    ringbuffer_exchange(std::string name, size_t ns, bool SisR,
                manager& cm, expect_info exp) :
        ringbuffer_exchange(NULL, name, ns, SisR, cm, exp) {}

    ~ringbuffer_exchange() noexcept(false) {
        for (auto& kv : rings) delete kv.second;
    }

    size_t size () const {
        return rings.size();
    }

    typename std::unordered_map<uint32_t,ringbuffer*>::const_iterator cbegin(){
        return rings.cbegin();
    }
    typename std::unordered_map<uint32_t,ringbuffer*>::const_iterator cend(){
        return rings.cend();
    }

    inline wrid_set push_tail(std::vector<ringbuffer::rb_sge>& payloads){ 
        assert(payloads.size() > 0);
        return rings[my_id]->push_tail(payloads);
    }
    
    inline wrid_set push_tail(void* ptr, size_t sz){
        return rings[my_id]->push_tail(ptr,sz);
    }

    inline wrid_set push_tail_to(node_set& receipients,
            std::vector<ringbuffer::rb_sge>& payloads){
        assert(payloads.size()>0);
        return rings[my_id]->push_tail_to(receipients, payloads);
    }
    inline wrid_set push_tail_to(node_set& receipients, void* ptr, size_t sz){
        return rings[my_id]->push_tail_to(receipients,ptr,sz);
    }
    inline wrid_set push_tail_to(uint32_t receipient, void* ptr, size_t sz){
        return rings[my_id]->push_tail_to(receipient,ptr,sz);
    }

    inline bool read_head(uint32_t node_id, ringbuffer::rb_sge& out){
        return rings[node_id]->read_head(out);
    }

    inline void free(uint32_t node_id, void* ptr){
        rings[node_id]->free(ptr);
    }

    inline ringbuffer* rb_at (uint32_t id) {
        return rings.at(id);
    }

protected:
    void on_join_request(uint32_t node_id, std::string_view args) override {
        rings[node_id] = new ringbuffer(this,"ring" + to_string(node_id), 
            node_id, num_slots, senderIsReceiver, mgr());
    }

};

} // namespace loco

