/* * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * *
 * Distributed under BSD 3-Clause license.                                   *
 * Copyright by The HDF Group.                                               *
 * Copyright by the Illinois Institute of Technology.                        *
 * All rights reserved.                                                      *
 *                                                                           *
 * This file is part of Hermes. The full Hermes copyright notice, including  *
 * terms governing use, modification, and redistribution, is contained in    *
 * the COPYING file, which can be found at the top directory. If you do not  *
 * have access to the file, you may request a copy from help@hdfgroup.org.   *
 * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * * */

#ifndef INCLUDE_HCL_COMMON_CONFIGURATION_MANAGER_H
#define INCLUDE_HCL_COMMON_CONFIGURATION_MANAGER_H

#include <hcl/common/debug.h>
#include <hcl/common/enumerations.h>
#include <hcl/common/singleton.h>
#include <fstream>
#include <vector>
#include <hcl/common/data_structures.h>
#include "typedefs.h"
#include <boost/thread/mutex.hpp>

namespace hcl{

    class ConfigurationManager {
    private:
        boost::mutex file_load;
    public:
        uint16_t RPC_PORT;
        uint16_t RPC_THREADS;
        RPCImplementation RPC_IMPLEMENTATION;
        int MPI_RANK, COMM_SIZE;
        CharStruct TCP_CONF;
        CharStruct VERBS_CONF;
        CharStruct VERBS_DOMAIN;
        really_long MEMORY_ALLOCATED;

        bool IS_SERVER;
        uint16_t MY_SERVER;
        int NUM_SERVERS;
        bool SERVER_ON_NODE;
        CharStruct SERVER_LIST_PATH;
        std::vector<CharStruct> SERVER_LIST;
        CharStruct BACKED_FILE_DIR;

        bool DYN_CONFIG;  // Does not do anything (yet)

      ConfigurationManager():
              SERVER_LIST(),
              BACKED_FILE_DIR("/dev/shm"),
              MEMORY_ALLOCATED(1024ULL * 1024ULL * 128ULL),
              RPC_PORT(9000), RPC_THREADS(1),
#if defined(HCL_ENABLE_RPCLIB)
              RPC_IMPLEMENTATION(RPCLIB),
#elif defined(HCL_ENABLE_THALLIUM_TCP)
        RPC_IMPLEMENTATION(THALLIUM_TCP),
#elif defined(HCL_ENABLE_THALLIUM_ROCE)
        RPC_IMPLEMENTATION(THALLIUM_ROCE),
#endif
              TCP_CONF("ofi+sockets"), VERBS_CONF("ofi-verbs"), VERBS_DOMAIN("mlx5_0"),
              IS_SERVER(false), MY_SERVER(0), NUM_SERVERS(1),
              SERVER_ON_NODE(true), SERVER_LIST_PATH("./server_list"), DYN_CONFIG(false) {
          AutoTrace trace = AutoTrace("ConfigurationManager");
          MPI_Comm_size(MPI_COMM_WORLD, &COMM_SIZE);
          MPI_Comm_rank(MPI_COMM_WORLD, &MPI_RANK);
      }

        std::vector<CharStruct> LoadServers(){
          file_load.lock();
          SERVER_LIST=std::vector<CharStruct>();
          fstream file;
          file.open(SERVER_LIST_PATH.c_str(), ios::in);
          if (file.is_open()) {
              std::string line;

              while (getline(file, line)) {
                  CharStruct server_node_name;
                  if (!line.empty()) {
                        const size_t npos = CharStruct::npos;
                        // accept names in format <hostname> [<slots=n],
                        // which is how LOCO sets it up -GH
                        size_t div = line.find_first_of(' ');
                        if (line.find_first_of(' ', div+1) != npos) {
                            throw std::runtime_error("Malformed server name");
                        }

                        size_t count;
                        if (div != npos) {
                            server_node_name = line.substr(0, div);
                            if (line.compare(div+1, 6, "slots=")) {
                                throw std::runtime_error("Malformed server options");
                            }
                            count = std::stoull(line.substr(div+7));
                        } else {
                            // no special network
                            server_node_name = line;
                            count = 1;
                        }
                        // server list is list of hostnames
                        for(size_t i=0; i < count; ++i){
                          SERVER_LIST.emplace_back(server_node_name);
                        }
                  }
              }
          } else {
              throw std::runtime_error("Can't open server list file");
          }
          NUM_SERVERS = SERVER_LIST.size();
          file.close();
          file_load.unlock();
          return SERVER_LIST;
      }
      void ConfigureDefaultClient(std::string server_list_path=""){
          if(server_list_path!="") SERVER_LIST_PATH = server_list_path;
          LoadServers();
          IS_SERVER=false;
          MY_SERVER=MPI_RANK%NUM_SERVERS;
          SERVER_ON_NODE=false;
      }

        void ConfigureDefaultServer(std::string server_list_path=""){
            if(server_list_path!="") SERVER_LIST_PATH = server_list_path;
            LoadServers();
            IS_SERVER=true;
            MY_SERVER=MPI_RANK%NUM_SERVERS;
            SERVER_ON_NODE=true;
        }
    };

}

#endif //INCLUDE_HCL_COMMON_CONFIGURATION_MANAGER_H
