/*
Copyright (c) 2018, IMDEA Software Institute, Madrid

3-Clause BSD License

Redistribution and use in source and binary forms, with or without 
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this 
list of conditions and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice, 
this list of conditions and the following disclaimer in the documentation 
and/or other materials provided with the distribution.

3. Neither the name of the copyright holder nor the names of its contributors 
may be used to endorse or promote products derived from this software without 
specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND 
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED 
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE 
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE 
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL 
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR 
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER 
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, 
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE 
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
*/

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <map>
#include <thread>
#include <time.h>
#include <cstring>

#include "loco.h"
#include "node_info.h"

using namespace std;
using namespace loco;

int main(int argc, char** argv) {
	srand(time(NULL));
    unsigned long max_node = 0;
    if (argc == 2) {
        max_node = stoul(argv[1]);
        if (max_node == 0) {
            cout << "Invalid max node value " << argv[1] << endl;
            return 1;
        }
    } else if (argc > 2) {
        cout << "Usage: " << argv[0] << "[<max node>]" << endl;
        return 1;
    }

	// input the ip addresses, and build the list of expected nodes
	map<uint32_t, string> ip_addrs;
    uint32_t node_id = read_node_info(ip_addrs, max_node);

	cout<<"starting..."<<endl;

	manager cm(ip_addrs, node_id);
	ringbuffer_exchange rings("rings", 20, false, cm,
        channel::expect_map_peers(node_id, ip_addrs));

	cm.wait_for_ready();

	int num_msgs = 75;
	for(size_t k = 0; k<ip_addrs.size(); k++){
		if(node_id==k) { // sender
			for(int i = 0; i<num_msgs; ){
				bool b = (bool) rings.push_tail(&i,sizeof(i));
				if(b){
					cout<<"S:"<<i<<endl;
					i++;
				}
			}
		}
		else{  // receiver
			std::pair<void*,size_t> out;
			for(int i = 0; i<num_msgs; ){
				bool rdy = rings.read_head(k,out);
				if(rdy){
					assert(out.second==sizeof(int));
					int* j = (int*)out.first;
					cout<<"R:"<<*j<<endl;
					i++;
					rings.free(k,out.first);
				}
			}
		}
	}

	cout<<"Completed ringbuffer test"<<endl;

	return 0;
}
