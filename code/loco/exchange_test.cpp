/*
*
* (c) 2025 Regents of the University of Colorado
*
*/

#include "loco.h"
#include "broker.h"
#include "node_info.h"
#include <iostream>

template <class BPT>
using test_item_map = std::unordered_map<uint32_t, std::vector<BPT>>;

using TEST_TYPE = uint32_t;


using namespace std;
using namespace loco;

template <class BPT>
void check (const test_item_map<BPT>& items, uint32_t match_val) {
    for (auto it = items.begin(); it != items.end(); ++it) {
        uint32_t node_id = it->first;
        for (size_t i = 0; i < it->second.size(); ++i) {
            if (*(it->second[i]) != match_val) {
                throw std::runtime_error("Item mismatch!");
            }
        }
    }
}

const uint32_t ITER_COUNT = 1000000;

template <class DBT>
void do_test (loco::exchange<DBT>& exc,
        const test_item_map<broker::const_ptr<TEST_TYPE>>& r_items,
        std::vector<broker::mut_ptr<TEST_TYPE>>& l_items,
        loco::barrier& bar)
{
    std::vector<timespec> lats;
    lats.reserve(ITER_COUNT);
    for (auto& l_pt : l_items) {
        *l_pt = 0;
    }
    exc.push_broadcast();
    bar.waiting();

    timespec t0 = clock_now();
    for (uint32_t i = 0; i < ITER_COUNT; ++i) {
        exc.update();
        check(r_items, i);

        for (auto& l_pt : l_items) {
            *l_pt = i+1;
        }
        exc.push_broadcast();
        bar.waiting();

        timespec t1 = clock_now();
        lats.push_back(t1 - t0);
        t0 = t1;
    }

    auto msd = mean_stdev(lats);
    cout << "\nMean tick latency: " << (msd.first*1e9)
        << " ns [sd: " << (msd.second*1e9) << " ns]\n";
}

template <class DBT>
test_item_map<broker::const_ptr<TEST_TYPE>>
setup (loco::exchange<DBT>& exc, unsigned item_count,
       uint32_t max_node, uint32_t myid,
       std::vector<broker::mut_ptr<TEST_TYPE>>& my_items)
{

    my_items.clear();
    for (unsigned i = 0; i < item_count; ++i) {
        std::string name = "item" + std::to_string(i);
        my_items.push_back(exc.template publish_local<TEST_TYPE>(name));
    }
    
    test_item_map<broker::const_ptr<TEST_TYPE>> item_map;
    for (uint32_t id = 0; id < max_node; ++id) {
        if (id == myid) continue;

        std::vector<broker::const_ptr<TEST_TYPE>> ivec;
        for (unsigned i = 1; i < item_count; ++i) {
            std::string name = "item" + std::to_string(i);
            ivec.push_back(exc.template subscribe_remote<TEST_TYPE>(id, name));
        }

        item_map.insert(std::make_pair(id, ivec));
    }

    return item_map;
}

template <class DBT>
std::vector<broker::void_ptr>
setup_array(loco::exchange<DBT>& exc, unsigned item_count,
    uint32_t myid, uint32_t max_node) 
{
    size_t data_sz = item_count * sizeof(uint32_t);
    exc.template publish_local_untyped("data", data_sz);

    std::vector<broker::void_ptr> rdats;
    for (uint32_t id = 0; id < max_node; ++id) {
        if (id == myid) continue;
        rdats.push_back( exc.template subscribe_remote_untyped(id, "data", data_sz) );
    }
    return rdats;
}

template <class DBT>
void do_array_test(loco::exchange<DBT>& exc,
        std::vector<broker::void_ptr>& rdats,
        size_t item_count, loco::barrier bar)
{
    auto ldat = exc.template get_local_untyped("data");
    std::vector<timespec> lats;
    lats.reserve(ITER_COUNT);

    uint32_t* ldpt = (uint32_t*) (void*) ldat;
    for (size_t j = 0; j < item_count; ++j) {
        ldpt[j] = 0;
    }
    exc.push_broadcast();
    bar.waiting();

    timespec t0 = clock_now();
    for (uint32_t i = 0; i < ITER_COUNT; ++i) {
        exc.update();

        for (auto& rd: rdats) {
            const uint32_t* rdpt = (const uint32_t*) (const void*) rd;
            for (size_t j = 0; j < item_count; ++j) {
                if (rdpt[j] != i) {
                   throw std::runtime_error("Phase mismatch!");
                }
            }
        }

        uint32_t* ldpt = (uint32_t*) ldat;
        for (size_t j = 0; j < item_count; ++j) {
            ldpt[j] = i+1;
        }
        exc.push_broadcast();
        bar.waiting();

        timespec t1 = clock_now();
        lats.push_back(t1 - t0);
        t0 = t1;
    }

    auto msd = mean_stdev(lats);
    cout << "\nMean tick latency: " << (msd.first*1e9)
        << " ns [sd: " << (msd.second*1e9) << " ns]\n";
}

int main (int argc, char** argv) {
    if (argc < 2 || argc > 3) {
        std::cout << "Usage: " << argv[0] << " <item count> [<max node>]\n" << std::flush;
        return 1;
    }

    unsigned item_count = strtoul(argv[1], NULL, 10);
    if (!item_count) {
        std::cout << "Invalid item count " << argv[1] << '\n';
        return 1;
    }

    unsigned max_node = 0;
    if (argc == 3) {
        max_node = strtoul(argv[2], NULL, 10);
        if (!max_node) {
            std::cout << "Invalid max node " << argv[2] << '\n';
            return 1;
        }
    }

    std::cout << "Linking..." << std::flush;
    std::map<uint32_t, std::string> node_addrs;
    uint32_t myid = read_node_info(node_addrs, max_node);

    channel_manager CM (node_addrs, myid);

    rb_exchange rb_exc ("rb_exc", CM);
    sg_exchange sg_exc ("sg_exc", CM);
    std::vector<broker::mut_ptr<TEST_TYPE>> my_rb_ivec, my_sg_ivec;

    loco::barrier bar ("bar", CM, max_node);

    if (max_node == 0) max_node = node_addrs.size();
    auto rb_rdat = setup_array(rb_exc, item_count, myid, max_node);
    auto sg_rdat = setup_array(sg_exc, item_count, myid, max_node);

    std::vector<timespec> lats;

    CM.connect();
    bar.waiting();
    cout << "done.\nTesting RB exchange..." << flush;
    
    // the rb_exchange has an extra message due to setup requirements, we need to skip it
    rb_exc.update();

    //do_test(rb_exc, rb_imap, my_rb_ivec, bar);
    do_array_test(rb_exc, rb_rdat, item_count, bar);

    bar.waiting();
    cout << "done.\nTesting SG exchange..." << flush;

    //do_test(sg_exc, sg_imap, my_sg_ivec, bar);
    do_array_test(sg_exc, sg_rdat, item_count, bar);

    bar.waiting();
    cout << "done." << endl;
    return 0;
}
