#pragma once
/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "mem_ref.h"

namespace loco {

class memory_region;
class manager;

class rdma_op {
    friend memory_region;
    friend manager;
    static constexpr size_t MAX_SGE = 4;
    static constexpr ibv_wr_opcode NULL_OPCODE = IBV_WR_TSO;

    ibv_wr_opcode opcode = NULL_OPCODE;
    size_t num_sge = 0;
    uint64_t at_comp_add = 0;
    uint64_t at_swap = 0;
    ibv_sge sges[MAX_SGE];
    std::array<bool, MAX_SGE> sge_owned;

    std::vector<std::pair<memory_region*, size_t>> rmrs;

    protected:
    void post(const wrid_set& wrids, bool fenced, size_t iwrid = 0) const;

    public:
    void reset() {
        for (size_t i = 0; i < num_sge; ++i) {
            if (sge_owned[i]) {
                throw std::runtime_error("Leak of temporary mem_ref!");
            }
        }

        memset(sges, 0, sizeof(ibv_sge)*MAX_SGE);
        rmrs.clear();
        at_comp_add = at_swap = num_sge = 0ul;
        opcode = NULL_OPCODE;
    }

    bool op_needs_fence() const {
        return opcode == IBV_WR_RDMA_WRITE
            || opcode == IBV_WR_RDMA_WRITE_WITH_IMM;
        // TODO: does write with imm incur a fence? it does consume a rq entry
    }

    rdma_op() {
        sge_owned.fill(false);
        reset();
    }

    size_t lcount () const {
        return num_sge;
    }

    size_t rcount () const {
        return rmrs.size();
    }
    
    void add_remote(memory_region* rmr, size_t off) {
        rmrs.push_back(std::make_pair(rmr, off));
    }
    void set_remote_mem(memory_region** rems, size_t* offs, size_t count) {
        rmrs.clear();
        for (size_t i = 0; i < count; ++i) {
            add_remote(rems[i], offs[i]);
        }
    }

    template<class T>
    void add_local(mem_ref<T>* ref) {  
        if (num_sge >= MAX_SGE) {
            throw std::runtime_error("Too many local memory segments");
        }
        sge_owned[num_sge] = ref->fill_sge(sges[num_sge]);
        ++num_sge;
    }

    template<class T>
    void set_local_mem(mem_ref<T>** refs, size_t count) {
        for (size_t i = 0; i < count; ++i) {
            add_local(refs[i]);
        }
    }

    template<class T>
    void make_write(mem_ref<T>** srcs, size_t num_src,
        memory_region** dests, size_t* offs, size_t num_dests)
    {
        set_local_mem(srcs, num_src);
        set_remote_mem(dests, offs, num_dests);
        opcode = IBV_WR_RDMA_WRITE;
    }

    template<class T>
    void make_write(mem_ref<T>& src, memory_region** dests, size_t* offs, size_t num_dest)
    {
        mem_ref<T>* r = &src;
        make_write(&r, 1, dests, offs, num_dest);
    }

    template<class T>
    void make_read(mem_ref<T>& dest, memory_region* src, size_t off)
    {
        mem_ref<T>* r = &dest;
        set_local_mem(&r, 1);
        set_remote_mem(&src, &off, 1);
        opcode = IBV_WR_RDMA_READ;
    }
    // a read to multiple local buffers could be easily implemented, 
    // if it is needed

    template<class T>
    void make_fai(mem_ref<T>& result, memory_region* rloc, size_t off, size_t inc)
    {
        static_assert(std::is_same<T, uint64_t>::value,
            "Atomic operations are only supported on uint64 or equivalent types");
        mem_ref<T>* r = &result;
        set_local_mem(&r, 1);
        set_remote_mem(&rloc, &off, 1);
        opcode = IBV_WR_ATOMIC_FETCH_AND_ADD;
        at_comp_add = inc;
    }
    // same for cas
   
    template<class T>
    mem_ref<T> get_ref(size_t idx) {
        if (idx >= num_sge) {
            throw std::runtime_error("Requested ref out of range");
        }
        if (sges[idx].length != sizeof(T)) {
            throw std::runtime_error("Size mismatch for requested type ref");
        }
        return mem_ref<T>(sges[idx]);
    }

    template<class T>
    mem_ref<T> get_owned_ref(manager& cm, size_t idx) {
        if (idx >= num_sge) {
            throw std::runtime_error("Requested ref out of range");
        }
        if (sges[idx].length != sizeof(T)) {
            throw std::runtime_error("Size mismatch for requested ref type");
        }
        if (!sge_owned[idx]) {
            throw std::runtime_error(
                "This rdma_op does not own this ref, so cannot transfer ownership");
        }
        sge_owned[idx] = false;
        return mem_ref<T>(cm, sges[idx]);
    }

    mem_ref<void> get_owned_ref(manager& cm, size_t idx); 

    void free_owned_refs(manager& cm); 

    void set_opcode(ibv_wr_opcode code) {
        opcode = code;
        switch(opcode) {
        case IBV_WR_ATOMIC_FETCH_AND_ADD:
        case IBV_WR_RDMA_READ:
            if (rmrs.size() > 1) {
                throw std::runtime_error("Cannot perform read/atomic on multiple remotes");
            }
            break;
        case IBV_WR_RDMA_WRITE:
            break;
        default:
            throw std::runtime_error("Unimplemented ibverbs op");
        }
    }

    void set_compadd(uint64_t v) {
        at_comp_add = v;
    }

    void set_swap(uint64_t v) {
        at_swap = v;
    }
};

} // namespace loco
