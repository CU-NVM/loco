/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <iostream>
#include <string>

#include "loco.h"
#include "timeops.h"
#include "node_info.h"

using namespace loco;

void id_query(uint32_t id, const volatile uint32_t& should_be_id) {
    if (id != should_be_id) throw std::runtime_error("ID mismatch!");
}

int main (int argc, char** argv) {
    
	uint32_t max_node = 0;
	if (argc == 2) {
		max_node = strtoul(argv[1], NULL, 10);
		if (max_node == 0) {
			std::cout << "Invalid max node value " << max_node << '\n';
			return 1;
		}
	} else if (argc > 2) {
		std::cout << "Usage: " << argv[0] << " [<max node>]" << '\n';
		return 1;
	}

	std::cout << "Linking..." << std::flush;
	srand(time(NULL));
	uint32_t num_nodes, node_id;
	std::map<uint32_t, std::string> ip_addrs;

	node_id = read_node_info(ip_addrs, max_node);

	channel_manager cm(ip_addrs, node_id);
    
    sst_var<uint32_t> id_sst("idz", cm);
    barrier bar("bar", cm, max_node);

    cm.connect();
    std::cout << "done.\nRunning test..." << std::flush;

    bar.waiting();
    id_sst.store_mine(cm.my_id());
    ack_key ack;
    ack += id_sst.pull_all();
    ack.wait();

    for (auto it = id_sst.cbegin(); it != id_sst.cend(); ++it) {
        if (it->second->load() != it->first)
            throw std::runtime_error("ID mismatch!");
    }

    std::cout << "done. Success!\n" << std::flush;
    return 0;
}

