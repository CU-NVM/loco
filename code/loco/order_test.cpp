/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <iostream>
#include <climits>

#include "loco.h"
#include "node_info.h"

using namespace loco;
using namespace std;

#define ITER_COUNT 0x100000000

class blipper {
    unsigned i = 0;

public:
    void blip () {
        static unsigned i = 0;
        if (i < 3) {
            cout << '.' << flush;
            ++i;
        } else {
            cout << "\b\b\b   \b\b\b" << flush;
            i = 0;
        }
    }

    void fixup() {
        while (i < 3) {
            cout << '.';
            ++i;
        }
        cout << flush;
    }
};

int main(int argc, char** argv) {
	uint32_t max_node = 0;
	if (argc == 2) {
		max_node = strtoul(argv[1], NULL, 10);
		if (max_node == 0) {
			cout << "Invalid max node value " << max_node << '\n';
			return 1;
		}
	} else if (argc > 2) {
		cout << "Usage: " << argv[0] << " [<max node>]" << '\n';
		return 1;
	}


	std::cout << "Linking..." << std::flush;
	srand(time(NULL));
	uint32_t num_nodes, node_id;
	map<uint32_t, string> ip_addrs;

	node_id = read_node_info(ip_addrs, max_node);

	channel_manager cm(ip_addrs, node_id);

    sst_var<uint64_t> mono ("mono", cm); 
    barrier bar ("bar", cm, max_node);
    map<uint32_t, uint64_t> last;

    cm.connect();
    cout << "done.\nTesting ordering" << flush;

    mono.store_mine(0);
    mono.push_broadcast();
    for (auto it = mono.cbegin(); it != mono.cend(); ++it) {
        last[it->first] = 0;
    }
    bar.waiting();

    blipper blippy;
    for (uint64_t i = 0; i < ITER_COUNT; ++i) {
        mono.store_mine(mono.mine() + 1);
        ack_key ack;
        ack += mono.push_broadcast();
        ack.wait();
        for (auto it = mono.cbegin(); it != mono.cend(); ++it) {
            uint64_t v = it->second->load();
            if (last[it->first] > v) {
                throw runtime_error("Ordering violation!");
            } else if (last[it->first] < v) {
                last[it->first] = v;
            }
        }
        if (!(i % USHRT_MAX)) {
            blippy.blip();
        }
    }
    blippy.fixup();

    bar.waiting();
    
    for (auto it = mono.cbegin(); it != mono.cend(); ++it) {
        if (it->second->load() != ITER_COUNT) {
            throw runtime_error("Node did not finish!");
        }
    }
    cout << "done.\nTest successful!\n" << flush;
    return 0;
}
