#pragma once
/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
namespace loco {

class rdma_op;

template<class T>
class mem_ref {
    friend rdma_op;

    manager* cm;
    ibv_sge mem;
    bool temp = false;
    // if 'shared' is true, we do not pass ownership of the
    // underlying memory to the caller of `fill_sge`. Only
    // has an effect if temp == true
    bool shared = false;
    
    // construct non-owned
    mem_ref(const ibv_sge& in) : cm(NULL), mem(in) {}
    mem_ref(manager& m, const ibv_sge& in) : cm(&m), mem(in), temp(true) {} 

    void reset() {
        cm = NULL;
        temp = shared = false;
        mem = (ibv_sge) {0, 0, 0};
    }

    void take_over(mem_ref&& oth) {
        cm = oth.cm;
        temp = oth.temp;
        shared = oth.shared;
        mem = oth.mem;
        oth.temp = false;
        oth.reset();
    }

    protected:
    bool fill_sge(ibv_sge& sge) {
        sge = mem;
        if (temp && !shared) {
            reset();
            return true;
        } else {
            return false;
        }
    }

    public:
    void set_shared () {
        assert(!shared);
        if (!temp) {
            throw std::runtime_error("Can only set temporary references as shared");
        }
        shared = true;
    }

    void clear_shared () {
        assert(shared);
        if (!temp) {
            assert(cm);
            throw std::runtime_error(
                "Can only set temporary references as non-shared");
        }
        shared = false;
    }

    bool is_shared() const {
        return shared || !cm;
    }

    template<class U = T, 
        typename std::enable_if<!std::is_same<U, void>{}, bool>::type = true>
    volatile U& get() const {
        return *(volatile U*) mem.addr;
    }

    template<class U = T, 
        typename std::enable_if<!std::is_same<U, void>{}, bool>::type = true>
    void set(U val) {
        *(U*) mem.addr = val;
    }

    volatile void* ptr() const {
        return (volatile void*) mem.addr;
    }
    
    // get empty memref
    mem_ref() : cm(NULL), mem((ibv_sge) {0, 0, 0}) {}

    // get typed temporary
    mem_ref(manager& m) : cm(&m), temp(true) {
        mem.length = sizeof(T);
        mem.addr = (uint64_t) cm->get_tempmem(mem.length, mem.lkey);
    }
    
    // typed from existing mem
    mem_ref(memory_region* mr, size_t off) : cm(NULL) {
        mem.addr = (uint64_t) mr->get_vaddr() + off;
        if (mem.addr % alignof(T)) {
            throw std::runtime_error(
                    "Destination memory is not aligned to type requirements!");
        }
        mem.lkey = mr->get_lkey();
        mem.length = sizeof(T);
    }

    void destroy() {
        if (temp) {
            assert(cm);
            cm->free_tempmem((void*) mem.addr, mem.length);
        }
        reset();
    }
    
    ~mem_ref() {
        destroy();
    }

    // get untyped temporary (T = void)
    mem_ref(manager& m, size_t len) : cm(&m), temp(true) {
        static_assert(std::is_same<T, void>{},
                "This constructor can only be used with void memrefs");
        mem.length = len;
        mem.addr = (uint64_t) cm->get_tempmem(mem.length, mem.lkey);
    }

    // untyped from existing mem
    mem_ref(memory_region* mr, size_t off, size_t len) 
        : cm(NULL), temp(false) 
    {
        static_assert(std::is_same<T, void>{},
                "This constructor can only be used with void memrefs");
        mem.length = len;
        mem.addr = (uint64_t) mr->get_vaddr() + off;
        mem.lkey = mr->get_lkey();
    }    

    // copy existing object into temporary
    template<class U = T, 
        typename std::enable_if<!std::is_same<U, void>{}, bool>::type = true>
    mem_ref(manager& m, const U& in) : mem_ref(m) {
        memcpy((void*) mem.addr, (const void*) &in, mem.length);
    }

    mem_ref& operator=(mem_ref&& oth) {
        // make self assignment a no-op
        if (this != &oth) {
            destroy();
            take_over(std::move(oth));
        }
        return *this;
    }

    mem_ref(mem_ref&& oth) {
        take_over(std::move(oth));
    }

    mem_ref(const mem_ref&) = delete;
};

} // namespace loco
