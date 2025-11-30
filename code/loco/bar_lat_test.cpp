/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "node_info.h"

#include "loco.h"
#include "timeops.h"

using namespace loco;
using namespace std;

#define TEST_ITERS 1000000u

constexpr bool DO_FENCE = false;

int main(int argc, char** argv) {
	map<uint32_t, string> ip_addrs;
    unsigned long max_node = 0;
    if (argc == 2) {
        max_node = strtoul(argv[1], NULL, 10);
        if (max_node == 0) {
            cout << "Invalid max node " << argv[1] << endl;
            return 1;
        }
    } else if (argc > 2) {
        cout << "Usage: " << argv[0] << " [<max node>]" << endl;
        return 1;
    }

	uint32_t node_id = read_node_info(ip_addrs, max_node);
    size_t num_nodes = ip_addrs.size();

	cout << "Linking..." << std::flush;

	manager cm(ip_addrs, node_id);
	std::vector<timespec> deltas;

	barrier bar(NULL, "bar", cm, num_nodes, 1, DO_FENCE);

	cm.wait_for_ready();
	cout << "done.\nRunning test..." << std::flush;

	for (unsigned i = 0; i < TEST_ITERS; ++i) {
		timespec t0 = clock_now();
		bar.waiting();
		timespec t1 = clock_now();
		deltas.push_back(t1 - t0);
	}	

	cout << "done.\n" << std::flush;


    sort(deltas.begin(), deltas.end());
    timespec d_min = deltas.front();
    timespec d_max = deltas.back();
    timespec p50 = deltas[ deltas.size() / 2 ];
    timespec p90 = deltas[ 9 * deltas.size() / 10 ];
    timespec p99 = deltas[ 99 * deltas.size() / 100 ];
	auto ms = mean_stdev(deltas);

    cout << "mean=" << ms.first << " sd=" << ms.second
        << " median=" << to_double(p50) << " p90=" << to_double(p90) <<
        " p99=" << to_double(p99) << " min=" << to_double(d_min) <<
        " max=" << to_double(d_max) << '\n';

	return 0;
}
