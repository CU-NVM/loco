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

#include "loco.h"
#include "timeops.h"

using std::string;
using std::map;
using std::vector;
using std::cin;
using std::cout;
using std::endl;

using namespace loco;

/*
For a more standard test for pingpong, 
(distributed with RDMA) use:
# at server
ibv_rc_pingpong -d mlx4_0 -g0 -s64
# at client
ibv_rc_pingpong -d mlx4_0 -g0 192.168.0.1 -s64

# where s is size, ip is ip of server, and g is group
*/

int main() {
  srand(time(NULL));
  // test with 2 number of nodes
  int num_nodes = 2, node_id;
  // node_id should be 0 or 1
  cin >> node_id;

  // input the ip addresses
  map<uint32_t, string> ip_addrs;
  for(int i = 0; i < num_nodes; ++i) {
      cin >> ip_addrs[i];
  }

	cout<<"starting..."<<endl;

  channel_manager cm(ip_addrs, node_id);
  int remote_id = num_nodes - 1 - node_id;
	sst_var<int> sst_int("sst",cm);

	cm.connect();

	timespec start;
	timespec time_up;
	timespec now;
    start = clock_now();
	time_up=start;
	time_up.tv_sec+=10;
	now = start;

	timespec lat_start = now;

	int count = 1;
	while(now < time_up){
	  if(node_id == 0) {
				lat_start=now;
	      sst_int.store_mine(count);
	      sst_int.push_broadcast();
	      while(sst_int.at(1)!=count) {} 
        now = clock_now();
        cout<<"lat: "<< to_double(now - lat_start) <<endl;
        count++;
	  }
	  else{  // node_id==1
	      while(sst_int.at(0) != count) {}
	      sst_int.store_mine(count);
	      sst_int.push_broadcast();
				count++;
	  }
        now = clock_now();
	}

	cout<<"Completed ping test"<<endl;

  return 0;
}
