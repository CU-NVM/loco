README for Scripts 

Requirements:
- Python 3.8+
- fabric, lxml
- matplotlib, numpy (for plotting results)

Once the repository has been pulled, run `cloudlab_sync.py`
example sync command:
````
python3 cloudlab_sync.py -v --manifest <path/to/manifest> -u <cloudlab_username> --comparisons --ext-all
````

now that the cloudlab instance has been configured and necessary codes have been built. the other scripts
in this directory can be run. 
Below are some examples of how to use the various scripts:
````
python3 run_kvs.py <path/to/manifest> > ../data/kvstore/uniform_all.txt
python3 run_kvs_scythe.py <path/to/manifest> >  ../data/kvstore/uniform_scythe.txt
python3 run_bar_thrup.py <path/to/manifest> <1=do fence, 0=no fence> > ../data/micro/bar_thrup.txt
python3 run_msg_thrup.py <path/to/manifest> > ../data/micro/msg_thrup.txt
````

