/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <climits>
#include <random>
#include <array>

#include "loco.h"
#include "node_info.h"

using namespace std;
using namespace loco;

const unsigned TEST_ITERS = 100000;

const unsigned CHK_SLOT_COUNT = 1024;
typedef array<uint32_t, CHK_SLOT_COUNT> chk_atomic_t;

const unsigned CTR_SLOT_COUNT = MAX_CTR_VAR_SIZE / sizeof(uint32_t);
typedef array<uint32_t, CTR_SLOT_COUNT> max_ctr_atomic_t;

typedef uint64_t max_cpu_atomic_t;

// two valid states: either all zeros or (sender id + i) % node count
template <size_t SLOTS> 
bool check_valid(const sst_var<array<uint32_t, SLOTS>>& sst,
        map<uint32_t, unsigned>& zcounts)
{    
    for (auto it = sst.cbegin(); it != sst.cend(); ++it) {
        auto var = it->second->load();

        // check the first two to disambiguate the id=0 case
        if (var[0] == 0 && var[1] == 0) {
            for (unsigned i = 2; i < SLOTS; ++i) {
                if (var[i] != 0) return false;
            }
            ++zcounts[it->first];
        } else if (var[0] == it->first) {
            for (unsigned i = 1; i < SLOTS; ++i) {
                if (var[i] != (it->first + i) % sst.size()) return false;
            }
        } else return false;
    }
    return true;
}

// two valid states: zero or the node id
bool check_valid(const sst_var<max_cpu_atomic_t>& sst,
        map<uint32_t, unsigned>& zcounts)
{
    for (auto it = sst.cbegin(); it != sst.cend(); ++it) {
        max_cpu_atomic_t v = it->second->load();
        if (v != it->first &&
                ((v != 0 && it->first != 0) || (v != UINT_MAX && it->first == 0)))
        {
            return false;
        }
        if ((it->first != 0 && v == 0) || (it->first == 0 && v == UINT_MAX)) {
            ++zcounts[it->first];
        }
    }
    return true;
}

void print_zfracs(const map<uint32_t, unsigned> zcounts) {
    for (const auto& row : zcounts) {
        cout << '\t' << row.first << ' '
            << (double) row.second / (double) (TEST_ITERS*2) << '\n';
    }
}

void test_utils () {
    // test vmemcpy
    chk_atomic_t src = {0};
    chk_atomic_t dest;
    for (unsigned i = 0; i < CHK_SLOT_COUNT; ++i) {
        src[i] = i;
    }

    const volatile chk_atomic_t* src_vpt = &src;
    volatile chk_atomic_t* dest_vpt = &dest;

    vmemcpy(src_vpt, dest_vpt);
    if (dest != src) {
        throw std::runtime_error("Vmemcpy test failed!");
    }

    // test hash
    uint32_t s_hash = loco::crc32(&src);
    uint32_t d_hash = loco::crc32(&dest);

    if (s_hash != d_hash) {
        throw std::runtime_error("Hash test failed!");
    }

    memset(&dest, 42, sizeof(chk_atomic_t));
    s_hash = loco::crc32(&src);
    d_hash = loco::crc32(&dest);

    if (s_hash == d_hash) {
        throw std::runtime_error("Hash test failed!");
    }
}

void dotblip(unsigned& idx) {
    if (idx == 3) {
        idx = 0;
        cout << "\b\b\b   \b\b\b" << flush;
    } else {
        ++idx;
        cout << '.' << flush;
    }
}

int main(int argc, char** argv) {

    srand(time(NULL));
    unsigned max_node = 0;
    if (argc == 2) {
        max_node = strtoul(argv[1], NULL, 10);
        if (!max_node) {
            std::cout << "Invalid max node " << argv[1] << '\n';
            return 1;
        }
    } else if (argc > 2) {
        std::cout << "Usage: %s [<max node>]\n" << std::flush;
        return 1;
    }

    // Setup network
    std::cout << "Linking..." << std::flush;
    std::map<uint32_t, std::string> node_addrs;
    uint32_t myid = read_node_info(node_addrs, max_node);
    
    channel_manager CM (node_addrs, myid);
    
    atomic_var atm_var("atomic", 0, CM);
    sst_var<max_cpu_atomic_t> cpu_var ("cpu_var", CM);
    sst_var<max_ctr_atomic_t> ctr_var ("ctr_var", CM);
    sst_var<chk_atomic_t> chk_var ("chk_var", CM);
    barrier bar("bar", CM, max_node);

    map<uint32_t, unsigned> cpu_zcounts, ctr_zcounts, chk_zcounts;

    CM.connect();
    cout << "done.\nTesting utility functions..." << flush;
    
    test_utils();

    cout << "done.\nTesting atomic_var CAS..." << flush;
    bar.waiting();

    unsigned qzcount[4] = {0};
    for (unsigned i = 0; i < TEST_ITERS; ++i) {
        uint64_t exp, des;
        if (rand() % 2) {
            exp = 1;
            des = 0;
        } else {
            exp = 0;
            des = 1;
        }
        
        if (!atm_var.compare_exchange(exp, des)) {
            if (des == 0) {
                assert(exp == 0);
                ++qzcount[0];
            } else {
                assert(exp == 1);
                ++qzcount[2];
            }
        } else {
            if (des == 1) {
                assert(exp == 0);
                ++qzcount[1];
            } else {
                assert(exp == 1);
                ++qzcount[3];
            }
        }
    }
    cout << "Qzcount:\n" << "\tF\tS\n" << "0\t" << qzcount[0] << '\t' << qzcount[1] << '\n';
    cout << "1\t" << qzcount[2] << '\t' << qzcount[3] << "\n\n";

    cout << "done.\nTesting CPU atomic..." << flush;

    max_cpu_atomic_t my_zero = (myid == 0) ? UINT_MAX : 0;
    cpu_var.store_mine(my_zero);
    cpu_var.push_broadcast();
    if (!check_valid(cpu_var, cpu_zcounts)) {
       throw runtime_error("Invalid initial state!");
    } 
    cpu_zcounts.clear();
    bar.waiting();

    for (unsigned i = 0; i < TEST_ITERS; ++i) {
        int r = rand();
        cpu_var.store_mine(myid);
        cpu_var.push_broadcast();

        if (!check_valid(cpu_var, cpu_zcounts)) {
           throw runtime_error("Invalid state encountered!");
        }
        if (r & 1) {
            sleep_some(r);
        }

        cpu_var.store_mine(my_zero);
        cpu_var.push_broadcast();

        if (!check_valid(cpu_var, cpu_zcounts)) {
           throw runtime_error("Invalid state encountered!");
        }
        if (!(r & 1)) {
            sleep_some(r);
        }
    }

    max_ctr_atomic_t null_ctr_struct = {0};
    max_ctr_atomic_t id_ctr_struct;
    
    for (unsigned i = 0; i < CTR_SLOT_COUNT; ++i) {
        id_ctr_struct[i] = (myid + i) % node_addrs.size();
    }

    cout << "done.\nZfracs:\n";
    print_zfracs(cpu_zcounts);
    cout <<"\nTesting counter atomic..." << flush;

    ctr_var.store_mine(null_ctr_struct);
    ctr_var.push_broadcast();
    if (!check_valid(ctr_var, ctr_zcounts)) {
       throw runtime_error("Invalid initial state!");
    }
    ctr_zcounts.clear();
    bar.waiting();

    for (unsigned i = 0; i < TEST_ITERS; ++i) {
        int r = rand();
        ctr_var.store_mine(id_ctr_struct);
        ack_key ack;
        ack += ctr_var.push_broadcast();
        ack.wait();

        if (!check_valid(ctr_var, ctr_zcounts)) {
           throw runtime_error("Invalid state encountered!");
        }
        if (r & 1) {
            sleep_some(r);
        }

        ctr_var.store_mine(null_ctr_struct);
        ack += ctr_var.push_broadcast();
        ack.wait();

        if (!check_valid(ctr_var, ctr_zcounts)) {
           throw runtime_error("Invalid state encountered!");
        }
        if (!(r & 1)) {
            sleep_some(r);
        }
    }
    bar.waiting();

    chk_atomic_t null_chk_struct = {0};
    chk_atomic_t id_chk_struct;
    
    for (unsigned i = 0; i < CHK_SLOT_COUNT; ++i) {
        id_chk_struct[i] = (myid + i) % node_addrs.size();
    }

    cout << "done.\nZfracs:\n";
    print_zfracs(cpu_zcounts);
    cout <<"\nTesting checksum atomic..." << flush;

    chk_var.store_mine(null_chk_struct);
    chk_var.push_broadcast();
    if (!check_valid(chk_var, chk_zcounts)) {
       throw runtime_error("Invalid initial state!");
    }
    chk_zcounts.clear();
    bar.waiting();

    for (unsigned i = 0; i < TEST_ITERS; ++i) {
        int r = rand();
        chk_var.store_mine(id_chk_struct);
        ack_key ack;
        ack += chk_var.push_broadcast();
        ack.wait();
        
        if (!check_valid(chk_var, chk_zcounts)) {
           throw runtime_error("Invalid state encountered!");
        }
        if (r & 1) {
            sleep_some(r);
        }

        chk_var.store_mine(null_chk_struct);
        ack += chk_var.push_broadcast();
        ack.wait();

        if (!check_valid(chk_var, chk_zcounts)) {
           throw runtime_error("Invalid state encountered!");
        }
        if (!(r & 1)) {
            sleep_some(r);
        }
    }
    bar.waiting();

    cout << "done.\nZfracs:\n";
    print_zfracs(chk_zcounts);
    cout << '\n' << flush;
    return 0;
}
