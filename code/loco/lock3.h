/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "loco.h"

#ifdef DEBUG_RDMA_LOCK
#include <iostream>
#define DEBUG_PUT(exp) std::cerr << exp
#define break_nondebug
#else
#define DEBUG_PUT(...)
#define break_nondebug break
#endif

namespace loco {

class mootex : public channel {
    static constexpr uint64_t ELECTOR_FLAG = (1ul << 63);
    static constexpr uint64_t GRANT_FLAG = (1ul << 62);
    static constexpr uint64_t FLAG_MASK = (ELECTOR_FLAG | GRANT_FLAG);

    // remote state word interface
    class ls_t;
    class rs_t {
    protected:
        uint64_t state;
        friend ls_t;
        rs_t (uint32_t node_id, owned_var<uint64_t>* l) 
            : state(l->load()), id(node_id) {}

    public:
        const uint32_t id;

        rs_t (const std::pair<uint32_t, owned_var<uint64_t>*>& kv)
                : state(kv.second->load()), id(kv.first) {}
    
        uint64_t ticket() const {
            return state & ~FLAG_MASK;
        }

        bool is_elector() const {
            return (bool) (state & ELECTOR_FLAG);
        }
        
        bool has_grant() const {
            return (bool) (state & GRANT_FLAG);
        }

        uint64_t operator() () const {
            return state;
        }

        bool operator== (rs_t& oth) const {
            return state == oth.state;
        }
    };

    // local state word interface
    class ls_t {
        owned_var<uint64_t>* live_state;
    public:
        rs_t copy;
        
        ls_t (uint32_t id, owned_var<uint64_t>* l) : live_state(l), copy(id, l) {}

        void set_elector() {
            copy.state |= ELECTOR_FLAG;
            live_state->store(copy.state);
        }

        void clear_elector() {
            copy.state &= ~ELECTOR_FLAG;
            live_state->store(copy.state);
        }

        void set_grant(uint64_t ticket) {
            assert(!(ticket & FLAG_MASK));
            copy.state = ticket | GRANT_FLAG;
            live_state->store(copy.state);
        }

        void clear_grant() {
            assert(copy.state & GRANT_FLAG);
            copy.state &= ~GRANT_FLAG;
            live_state->store(copy.state);
            live_state->push_broadcast();
        }
    };

    sst_var<uint64_t> state;
    ls_t lstate;
    
public:
    
    void lock () {
        // do the election to get a spot in line
        uint64_t max_ticket = lstate.copy.ticket();
        bool alone = true;
        bool participate = true;
        lstate.set_elector();
        DEBUG_PUT("REQUESTED LOCK, old ticket=" << lstate.copy.ticket() << '\n');
        do {
            DEBUG_PUT("PULL AND WAIT\n");
            ack_key ack;
            ack += state.pull_all();
            ack.wait();

            if (participate) {
                // if we see no other electors, we will exit the loop (win the election)
                //
                // if we see an elector with a lower ID, we remove our flag
                // and wait until someone else wins the election (increments the ticket)
                // 
                // if we see only electors with higher IDs, go around again
                alone = true;
                DEBUG_PUT("ELECTOR SEARCH:\n");
                for (auto it = state.cbegin(); it != state.cend(); ++it) {
                    if (it->first == my_id) continue;
                    const rs_t rstate (*it);
                    DEBUG_PUT("\tid=" << rstate.id << " ticket=" << rstate.ticket());
                    if (rstate.is_elector()) {
                        alone = false;
                        DEBUG_PUT(" ELECTOR");
                        if (rstate.id < my_id) {
                            lstate.clear_elector();
                            DEBUG_PUT(" PRIORITY");
                            participate = false;
                        }
                    }
                    if (rstate.has_grant()) { DEBUG_PUT(" GRANT"); }
                    if (rstate.ticket() > max_ticket) max_ticket = rstate.ticket();
                    DEBUG_PUT('\n');
                }
                DEBUG_PUT('\n');
            } else {
                DEBUG_PUT("DROP WAIT (prev max=" << max_ticket << "):\n");
                // wait until someone else wins the election
                uint64_t prev_max_ticket = max_ticket;
                for (auto it = state.cbegin(); it != state.cend(); ++it) {
                    const rs_t rstate(*it);
                    DEBUG_PUT("\tid=" << rstate.id << " ticket=" << rstate.ticket() << '\n'); 
                    if (rstate.ticket() > max_ticket) {
                        max_ticket = rstate.ticket();
                        break;
                    }
                }

                if (max_ticket > prev_max_ticket) {
                    DEBUG_PUT("RETURN TO ELECTION\n");
                    // someone else won, retry election
                    participate = true;
                    lstate.set_elector();
                }
                assert(!alone);
            }
        } while (!alone);

        // we are now in line for the lock
        lstate.set_grant(max_ticket + 1);
        assert(lstate.copy.ticket() == max_ticket+1);
        DEBUG_PUT("GOT GRANT " << lstate.copy.ticket() << '\n');

        // wait for all nodes with lower epochs to clear their GRANT flags
        bool my_turn;
        do {
            my_turn = true;
            DEBUG_PUT("WAIT FOR TURN (ticket=" << lstate.copy.ticket() << "):\n");
            for (auto it = state.cbegin(); it != state.cend(); ++it) {
                const rs_t rstate (*it);
                if (it->first == my_id) assert(rstate == lstate.copy);
                DEBUG_PUT("\tid=" << rstate.id << " ticket=" << rstate.ticket()); 
                if (rstate.has_grant()) { DEBUG_PUT(" GRANT"); }
                if (rstate.is_elector()) { DEBUG_PUT(" ELECTOR"); }
                if (rstate.has_grant() && rstate.ticket() < lstate.copy.ticket()) {
                    my_turn = false;
                }
                DEBUG_PUT('\n');
            }
            DEBUG_PUT('\n');
        } while (!my_turn);
        DEBUG_PUT("ACQUIRE LOCK\n");
    }

    void unlock() {
        lstate.clear_grant(); // also pushes
        DEBUG_PUT("RELEASE LOCK\n" << std::flush);
    }

    mootex(channel* parent, std::string name, channel_manager& cm) :
        channel(parent, name, cm), state(this, cm),
        lstate(my_id, state.var_at(my_id)) {}
    mootex(channel* parent, channel_manager& cm) : mootex(parent, "lock", cm) {}
    mootex(std::string name, channel_manager& cm) : mootex(NULL, name, cm) {}

    void on_join_request(uint32_t id, std::string& args) {}
    void on_connect(uint32_t id) {}

};

} // namespace loco

