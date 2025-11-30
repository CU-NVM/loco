#!/bin/bash

addr=$(head -1 ../memcached.conf)
port=$(awk 'NR==2{print}' ../memcached.conf)

# kill old me
sudo pkill memcached
wait

# launch memcached
memcached -u root -p ${port} -c 10000 -d -P /tmp/memcached.pid
sleep 1

# init 
echo -e "set serverNum 0 0 1\r\n0\r\nquit\r" | nc localhost ${port}
echo -e "set clientNum 0 0 1\r\n0\r\nquit\r" | nc localhost ${port}
wait
