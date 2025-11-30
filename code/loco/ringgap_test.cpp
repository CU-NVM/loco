/*
Copyright (c) 2018, IMDEA Software Institute, Madrid
Copyright (c) 2025, Regents of the University of Colorado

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
#include <cstring>

#include "node_info.h"

#include "loco.h"

using namespace loco;
using namespace std;

int main() {
	srand(time(NULL));
	uint32_t num_nodes, node_id;
	map<uint32_t, string> ip_addrs;

	node_id = read_node_info(ip_addrs);
	num_nodes = ip_addrs.size();
    uint32_t remote_id = (node_id + num_nodes -1)%num_nodes;

	cout<<"starting..."<<endl;

	channel_manager cm(ip_addrs, node_id);
	ringbuffer_exchange rings("rings", 4096, false, cm);

	cm.connect();


	int num_msgs = 50;
	char buf[30];
	for(unsigned k = 0; k<num_nodes; k++){
		if(node_id==k) { // sender
			for(int i = 0; i<num_msgs; i++){
				bool b = true;
				for(unsigned x = 0; x<num_nodes; x++){
					if(x==node_id){continue;}
					b = b && rings.push_tail_to(x,&i,sizeof(i));
				}
				assert(b);
				cout<<"S:"<<i<<endl;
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
				}
			}
		}
	}

	cout<<"Completed ringgap test"<<endl;

	return 0;
}
