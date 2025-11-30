/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#pragma once
#include "ack_key.h"
#include "rdma_op.h"
#include "mem_ref.h"

namespace loco {
using op_ack = std::pair<rdma_op, ack_key*>;
}

template<>
struct std::hash<loco::op_ack> {
    size_t operator() (loco::op_ack x) const noexcept {
        return std::hash<loco::ack_key*>{}(x.second);
    }
};

namespace std {

constexpr bool operator==(const loco::op_ack& a, const loco::op_ack& b) {
    return a.second == b.second;
}

}

namespace loco {

// helper class to free temporary memory used as the source of writes
// must be used as a thread-local/single-threaded object!
class mem_ref_deleter {
    std::unordered_set<std::pair<rdma_op, ack_key*>> in_prog;
    static constexpr size_t IN_PROG_RESERVE = 32;

    public:
    mem_ref_deleter() { in_prog.reserve(IN_PROG_RESERVE); }

    void poll_op_acks(manager& cm) {
        if (in_prog.empty()) return;

        auto it = in_prog.begin();
        while (it != in_prog.end()) {
            if (it->second->is_done()) {
                delete it->second;
                // cannot perform non-const operations on set contents
                rdma_op copy = it->first;
                copy.free_owned_refs(cm);

                auto d_it = it;
                ++it;
                in_prog.erase(d_it);
            } else ++it; 
        }
    }

    void add_op_ack(manager& cm, const rdma_op& op, ack_key* ack) {
        auto emplit = in_prog.insert(std::make_pair(op, ack));
        if (!emplit.second) throw std::runtime_error("Duplicate awaited ack key!");
        poll_op_acks(cm);
    }
};

} // namespace loco

