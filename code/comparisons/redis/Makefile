# Redis is downloaded from APT.
# This just generates a configuration
# for each per-thread instance we want to run.
MAX_INSTANCE=5
DIRNAME=cluster_conf
MEMTIER=./memtier_benchmark/memtier_benchmark

all: $(DIRNAME) $(MEMTIER)

$(DIRNAME): 
	python ./gen_redis_conf.py $@ $(MAX_INSTANCE)

$(MEMTIER):
	./build_memtier.sh

clean:
	$(MAKE) -C ./memtier_benchmark clean
	rm -rf $(DIRNAME)

