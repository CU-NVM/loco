/*
*
* (c) 2025 Regents of the University of Colorado
*
*/

// Only include this file in top-level driver code (not library code)

#pragma once

#include <vector>
#include <fstream>
#include <map>
#include <fcntl.h>
#include <unistd.h>

#include "util.h" // sys_error

using std::string;
using std::map;
using std::fstream;

/**
 * @brief reads cluster node information from self-generated file 'in.txt'.
 *  Node id and ip addresses are assigned.
 *
 * @param ip_addrs Map of IP addresses of nodes.
 * @param max_nodes Max number of nodes to process (in ID order), or 0 for all nodes.
 *
 * @return ID of this node
 */
uint32_t read_node_info(std::map<uint32_t, string> &ip_addrs, unsigned max_nodes = 0) {
	fstream f;
	f.open("../in.txt");
    uint32_t my_id;
	f >> my_id;
    f.get(); // discard newline
	
    uint32_t n = 0;
	while(f.peek() != EOF && (!max_nodes || n<max_nodes)) {
		f >> ip_addrs[n];
		f.get();
		n++;
	}

	return my_id;
}

void sleep_some(int r) {
    timespec sleepy = {0, (long) (r % 100000)};
    int s = nanosleep(&sleepy, NULL);
    if (s) throw std::runtime_error("can't sleep!");
}

// try to enable perf event collection
const char* PERF_FIFO_PATH = "./loco-perf-fifo";
const std::string PERF_ENABLE = "enable";
void try_start_perf () {
    // O_NONBLOCK handles the situation where the file exists,
    // but perf is not running.
    int pipe_fd = open(PERF_FIFO_PATH, O_WRONLY | O_NONBLOCK);
    if (pipe_fd < 0) {
        if (errno == ENOENT || errno == ENXIO) {
            return; // perf is not running, or not configured correctly
        } else {
            throw loco::sys_error(errno, "Error opening perf fifo");
        }
    }

    ssize_t s = write(pipe_fd, (void*) PERF_ENABLE.c_str(), PERF_ENABLE.size()); 
    if (s != (ssize_t) PERF_ENABLE.size()) {
        throw loco::sys_error(errno, "Error communicating with perf");
    }

    s = close(pipe_fd);
    if (s) {
        throw loco::sys_error(errno, "Error closing perf fifo");
    }
}


