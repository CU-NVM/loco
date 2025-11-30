/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "kvstore.h"
#include "barrier.h"
#include "node_info.h"

using namespace loco;
using namespace std;

static constexpr size_t KV_MAX_ITEMS = 1024; // per node

static constexpr size_t NUM_FIXED_INSERTS = 1000;

int main (int argc, char** argv) {
    uint32_t max_node = 0;
    if (argc > 2) {
        std::cout << "Usage: " << argv[0] << " [<max node>]\n";
        return 1;
    } else if (argc == 2) {
		max_node = strtoul(argv[1], NULL, 10);
		if (max_node == 0) {
			std::cout << "Invalid max node value " << argv[1] << '\n';
			return 1;
		}
    }

    std::cout << "Linking..." << std::flush;
    map<uint32_t, string> hosts;
    
    uint32_t my_id = read_node_info(hosts, max_node);

    manager cm (hosts, my_id);
    barrier bar("bar", cm, hosts.size());
    kvstore<uint64_t> kv("kv", cm, hosts.size(), KV_MAX_ITEMS, 1);

    cm.wait_for_ready();
    kv.launch_tracker();
    bar.waiting();
    std::cout << "...done.\nRunning test..." << std::flush;

    /* Insert a fixed set of keys based on our ID */
    for (uint64_t key = my_id * NUM_FIXED_INSERTS; key < (my_id+1) * NUM_FIXED_INSERTS; ++key) {
        kv.set(key, &key);
    }

    bar.waiting();

    /* Check the next node's fixed insertions. */
    uint32_t chk_id = (my_id+1) % max_node;
    for (uint64_t key = (chk_id) * NUM_FIXED_INSERTS; key < (chk_id+1) * NUM_FIXED_INSERTS; ++key) {
        const uint64_t* value = kv.get(key);
        if (!value) {
            throw std::runtime_error("Value missing!");
        }
        if (*value != key) {
            throw std::runtime_error("Value mismatch!");
        }
    }

    bar.waiting();
    /* Delete some of our own keys. */
    uint64_t delete_upto = (my_id * NUM_FIXED_INSERTS) + (NUM_FIXED_INSERTS / 2);
    for (uint64_t key = my_id * NUM_FIXED_INSERTS; key < delete_upto; ++key) {
        kv.remove(key);
    }
    
    bar.waiting();

    /* Check the next node's deletions. */
    uint64_t check_upto = (chk_id * NUM_FIXED_INSERTS) + (NUM_FIXED_INSERTS / 2);
    for (uint64_t key = chk_id * NUM_FIXED_INSERTS; key < (chk_id+1) * NUM_FIXED_INSERTS; ++key) {
        const uint64_t* value = kv.get(key);
        if (key < check_upto) {
            if (value) {
                throw std::runtime_error("Expected deletion still present!");
            }
        } else {
            if (!value) {
                throw std::runtime_error("Key missing!");
            }
            if (*value != key) {
                throw std::runtime_error("Value mismatch!");
            }
        }
    }
    
    bar.waiting();
    
    /* Re-insert the deleted keys. */
    uint64_t insert_upto = (my_id * NUM_FIXED_INSERTS) + (NUM_FIXED_INSERTS / 2);
    for (uint64_t key = my_id * NUM_FIXED_INSERTS; key < insert_upto; ++key) {
        kv.set(key, &key);
    }

    bar.waiting();

    /* Delete the same keys, this time with remote requests. */
    uint64_t remdel_upto = (chk_id * NUM_FIXED_INSERTS) + (NUM_FIXED_INSERTS / 2);
    for (uint64_t key = chk_id * NUM_FIXED_INSERTS; key < remdel_upto; ++key) {
        kv.remove(key);
    }

    bar.waiting();

    /* Check the deletions again. */
    for (uint64_t key = chk_id * NUM_FIXED_INSERTS; key < (chk_id+1) * NUM_FIXED_INSERTS; ++key) {
        const uint64_t* value = kv.get(key);
        if (key < remdel_upto) {
            if (value) {
                throw std::runtime_error("Expected deletion still present!");
            }
        } else {
            if (!value) {
                throw std::runtime_error("Key missing!");
            }
            if (*value != key) {
                throw std::runtime_error("Value mismatch!");
            }
        }
    }

    bar.waiting();

    std::cout << "done.\n";

    return 0;
}

