/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <iostream>
#include <random>

#include "kvstore.h"
#include "barrier.h"
#include "node_info.h"
#include "keydist.h"

static constexpr uint64_t BASE_SEED = 0xfeedbeebdaaf;
static constexpr timespec BENCH_DURATION = {20, 0}; // 20 s

void usage() {
    std::cout << "Usage: ./kv_bench " 
    << "<dist> <keyspace min> <keyspace max> <util ratio> <op ratios: rd:wr:del:ins> <node count> <thread count>"
    << std::endl;
}

using timevec = std::vector<timespec>;
#define USE_ASYNC 1

enum bench_map_op { INSERT_OP, DELETE_OP, READ_OP, WRITE_OP };

[[maybe_unused]]
static const char* bench_map_op_str(bench_map_op op) {
    switch (op) {
    case INSERT_OP:
        return "insert";
    case DELETE_OP:
        return "delete";
    case READ_OP:
        return "read";
    case WRITE_OP:
        return "write";
    default:
        throw std::runtime_error("bad op");
    }
}

class bench_thread_ctx {
    static constexpr uint64_t THREAD_OP_COUNT = 
        loco::kvstore<uint64_t>::MAX_ASYNC_PER_THREAD;

    loco::kvstore<uint64_t>* kv;
    std::mt19937_64 op_rng;
    loco::KeyDist* key_rng;
    pthread_barrier_t* bar;
    unsigned wrf;
    unsigned rdf;
    unsigned delf;
    unsigned insf;
    std::atomic<bool>* bench_done;
    size_t pre_inserts;
    uint64_t key_min;
    uint64_t key_max;
    uint64_t mytid;
    size_t thr_cnt;

    uint64_t read_succ, read_fail, write_succ, write_fail,
        ins_succ, ins_fail, del_succ, del_fail;

    public:
    bench_thread_ctx (loco::kvstore<uint64_t>* the_kv, uint64_t tid,
            size_t total_thrs, uint64_t seed, pthread_barrier_t* b,
            unsigned wfrac, unsigned rfrac, unsigned dfrac, unsigned ifrac,
            std::atomic<bool>* bdflag, size_t pre, uint64_t klb, uint64_t kub, 
            bool use_zipf) :
        kv(the_kv), op_rng(seed), key_rng(NULL), bar(b), wrf(wfrac), rdf(rfrac), 
        delf(dfrac), insf(ifrac), bench_done(bdflag), pre_inserts(pre), key_min(klb),
        key_max(kub), mytid(tid), thr_cnt(total_thrs) 
    {
        if (use_zipf) key_rng = new loco::ZipfianDist(seed, key_min, key_max);
        else key_rng = new loco::UniformDist(seed, key_min, key_max);

        // Note that we expect each vector to be filled to ~half the reserved space,
        // assuming an even distribution of successes and failures
        size_t key_space = kub - klb;
        double d_total = (double) (wrf + rdf + delf + insf);
        size_t w_reserve = (size_t) (((((double) wrf) / d_total)) * key_space);

        read_succ = read_fail = write_succ = write_fail
            = ins_succ = ins_fail = del_succ = del_fail = 0;
    } 

    ~bench_thread_ctx() {
#ifdef ZIPF_PRINT_KEYFREQS
        size_t total = read_succ + read_fail + write_succ + write_fail +
            ins_succ + ins_fail + del_succ + del_fail;
        loco::ZipfianDist* zd = dynamic_cast<loco::ZipfianDist*>(key_rng);
        if (zd) {
            std::cout << "THREAD " << mytid << " TOP 10 KEYS:\n";
            std::cout << zd->print_key_freqs(10, total) << "\n";
        }
#endif
        delete key_rng;
    }
        
    private:
    bench_map_op next_random_op () 
    {
        unsigned total = rdf + wrf + insf + delf;
        uint64_t rv = op_rng() % total;
        if (rv < rdf) {
            assert(rdf);
            return READ_OP;
        } else if (rv < rdf+wrf) {
            assert(wrf);
            return WRITE_OP;
        } else if (rv < rdf+wrf+insf) {
            assert(insf);
            return INSERT_OP;
        } else {
            assert(delf);
            return DELETE_OP;
        }
    }

    uint64_t next_random_key () {
        return (*key_rng)();
    }

#ifdef USE_ASYNC
    using compvec = std::vector<loco::kvstore<uint64_t>::kv_comp>;
    void async_next_op(compvec& comps, std::vector<bench_map_op>& ops,
            size_t i) {
        uint64_t key = next_random_key();
        ops[i] = next_random_op();
        DPRINTF("kv_bench: DO OP %s KEY %lu COMP %p", 
                    bench_map_op_str(ops[i]), key, &comps[i]); 

        switch (ops[i]) {
        case INSERT_OP:
            kv->async_try_insert(key, &key, comps[i]);
            break;
        case DELETE_OP:
            kv->async_try_remove(key, comps[i]);
            break;
        case READ_OP:
            kv->async_get(key, comps[i]);
            break;
        case WRITE_OP:
            kv->async_try_set(key, &key, comps[i]);
            break;
        default:
            throw std::runtime_error("Unknown op");
        }
    }

    void async_bench_loop (compvec& comps, std::vector<bench_map_op>& ops) 
    {
        assert(comps.size() == THREAD_OP_COUNT && comps.size() == ops.size());
        // initialize the opvec with the first set of operations,
        // to simplify the loop logic below
        for (size_t i = 0; i < THREAD_OP_COUNT; ++i) {
            assert(comps[i].is_done());
            async_next_op(comps, ops, i);
        }

        while (!bench_done->load()) {
            for (size_t i = 0; i < THREAD_OP_COUNT; ++i) {
                auto& comp = comps[i];
                if (comp.is_done() || kv->comp_complete(comp)) {
                    uint64_t* ctr = NULL;
                    switch(ops[i]) {
                    case INSERT_OP:
                        if (comp.is_success()) {
                            ctr = &ins_succ;
                        } else {
                            ctr = &ins_fail;
                        }
                        break;
                    case DELETE_OP:
                        if (comp.is_success()) {
                            ctr = &del_succ;
                        } else {
                            ctr = &del_fail;
                        }
                        break;
                    case READ_OP:
                        if (comp.is_success()) {
                            ctr = &read_succ;
                        } else {
                            ctr = &read_fail;
                        }
                        break;
                    case WRITE_OP:
                        if (comp.is_success()) {
                            ctr = &write_succ;
                        } else {
                            ctr = &write_fail;
                        }
                        break;
                    default:
                        throw std::runtime_error("Unknown op");
                    }

                    ++*(ctr);
                    comp.clear(true);

                    async_next_op(comps, ops, i);
                }
            }
        }
        
        // clean up our outstanding ops, but do not count them 
        // in the throughput totals
        size_t out_count;
        do {
            out_count = 0;
            for (size_t i = 0; i < THREAD_OP_COUNT; ++i) {
                if (!comps[i].is_done() && !kv->comp_complete(comps[i])) {
                    ++out_count;
                }
            }
        } while (out_count > 0);
    }
#else // !USE_ASYNC
    void sync_bench_loop () {
        while (!bench_done->load()) {
            uint64_t key = next_random_key();
            bench_map_op op = next_random_op();
            uint64_t* ctr = NULL;

            DPRINTF("kv_bench: DO OP %s KEY %lu", bench_map_op_str(op), key); 
            switch(op) {
            case INSERT_OP: {
                bool succ = kv->try_insert(key, &key);
                if (succ) {
                    ctr = &ins_succ;
                } else {
                    ctr = &ins_fail;
                }
                break;
            }
            case DELETE_OP: {
                bool succ = kv->try_remove(key);
                if (succ) {
                    ctr = &del_succ;
                } else {
                    ctr = &del_fail;
                }
                break;
            }
            case READ_OP: {
                const uint64_t* v = kv->get(key);
                if (v) {
                    ctr = &read_succ;
                } else {
                    ctr = &read_fail;
                }
                break;
            }
            case WRITE_OP: {
                bool succ = kv->try_set(key, &key);
                if (succ) {
                    ctr = &write_succ;
                } else {
                    ctr = &write_fail;
                }
                break;
            }
            default:
                throw std::runtime_error("Unknown op");
            }
            ++(*ctr);
        }
    }
#endif // USE_ASYNC

    public:
    void aggregate_results(uint64_t& r_succ, uint64_t& r_fail,
        uint64_t& w_succ, uint64_t& w_fail, uint64_t& d_succ,
        uint64_t& d_fail, uint64_t& i_succ, uint64_t& i_fail)
    {
        r_succ += read_succ;
        r_fail += read_fail;
        w_succ += write_succ;
        w_fail += write_fail;
        d_succ += del_succ;
        d_fail += del_fail;
        i_succ += ins_succ;
        i_fail += ins_fail;
    }

    void do_bench () {
#ifdef USE_ASYNC
        compvec comps (THREAD_OP_COUNT);
        std::vector<bench_map_op> ops (THREAD_OP_COUNT);
#endif
        [[maybe_unused]] int s = pthread_barrier_wait(bar);
        assert(s == 0 || s == PTHREAD_BARRIER_SERIAL_THREAD);
        /* Stage 1: pre-populate */
        for (uint64_t i = 0; i < pre_inserts; ++i) {
            if ((i % thr_cnt) == mytid) {
                kv->set(i, &i);
            }
        }

        // before global barrier
        s = pthread_barrier_wait(bar);
        assert(s == 0 || s == PTHREAD_BARRIER_SERIAL_THREAD);
        // after global barrier
        s = pthread_barrier_wait(bar);
        assert(s == 0 || s == PTHREAD_BARRIER_SERIAL_THREAD);

        /* Stage 2: measure */ 
#ifdef USE_ASYNC
        async_bench_loop(comps, ops);
#else
        sync_bench_loop();
#endif

    }

    static void bench_thread (bench_thread_ctx* self, uint64_t base_tid) {
        uint64_t bind_cpu = self->mytid - base_tid;
        bind_cpu += 1; // cq polling uses one CPU
        loco::thread_bind_cpu(bind_cpu);
        self->do_bench();
    }
};

void report_result(uint64_t succ, uint64_t fail, uint64_t total_ops) {
    uint64_t subtotal = succ + fail;
    double succ_rate = ((double) succ / (double) subtotal) * 100.0;
    double op_rate = ((double) subtotal / (double) total_ops) * 100.0;

    std::cout << "\t\tsucc: " << succ << " ops (" << succ_rate << " %)\n";

    std::cout << "\t\tfail: " << fail << " ops (" << (100.0 - succ_rate) << " %)\n";

    std::cout << "\t\ttotal: " << subtotal << " ops (" << op_rate << " %)\n";
}

int main (int argc, char** argv) {
    /* Parse args */
    if (argc != 8) {
        usage();
        return 1;
    }

    bool use_zipfian = false;
    std::string kdist (argv[1]);
    if (kdist == "zipfian") {
        use_zipfian = true;
    } else if (kdist != "uniform") {
        std::cout << "Unrecognized distribution type " << kdist << '\n';
        usage();
        return 1;
    }

    char* end_p = argv[2];
    unsigned long key_min = strtoul(argv[2], &end_p, 0);
    if (end_p == argv[2]) {
        std::cout << "Invalid keyspace min '" << argv[2] << "'\n";
        usage();
        return 1;
    }
    
    end_p = argv[3];
    unsigned long key_max = strtoul(argv[3], &end_p, 0);
    if (end_p == argv[3]) {
        std::cout << "Invalid keyspace max '" << argv[3] << "'\n";
        usage();
        return 1;
    }
    if (key_max <= key_min) {
        std::cout << "Keyspace max must be greater than keyspace min\n";
        usage();
        return 1;
    }

    end_p = argv[4];
    double util_rat = strtod(argv[4], &end_p);
    if (end_p == argv[4]) {
        std::cout << "Invalid utilization ratio '" << argv[4] << "'\n";
        usage();
        return 1;
    }
    if (util_rat < 0.0 || util_rat > 1.0) {
        std::cout << "Utilization ratio must be in range [0, 1]\n";
        usage();
        return 1;
    }

    // Integers describing the op distribution: writes:reads:insertions:deletions
    char* substr = argv[5];
    char* tok_pt = strchr(substr, ':');
    if (!tok_pt) {
        std::cout << "Missing : in op distribution argument\n";
        usage();
        return 1;
    }
    *tok_pt = 0;
    end_p = substr;
    unsigned long rdf = strtoul(substr, &end_p, 0);
    if (end_p == substr) {
        std::cout << "Invalid value '" << substr << "' in op distribution\n";
        usage();
        return 1;
    }
    ++tok_pt;
    substr = tok_pt;
    tok_pt = strchr(substr, ':');
    if (!tok_pt) {
        std::cout << "Missing : in op distribution argument\n";
        usage();
        return 1;
    }
    *tok_pt = 0;
    end_p = substr;
    unsigned long wrf = strtoul(substr, &end_p, 0);
    if (end_p == substr) {
        std::cout << "Invalid value '" << substr << "' in op distribution\n";
        usage();
        return 1;
    }
    ++tok_pt;
    substr = tok_pt;
    tok_pt = strchr(substr, ':');
    if (!tok_pt) {
        std::cout << "Missing : in op distribution argument\n";
        usage();
        return 1;
    }
    *tok_pt = 0;
    end_p = substr;
    unsigned long insf = strtoul(substr, &end_p, 0);
    if (end_p == substr) {
        std::cout << "Invalid value '" << substr << "' in op distribution\n";
        usage();
        return 1;
    }
    ++tok_pt;
    substr = tok_pt; // no colon after the last value
    end_p = substr;
    unsigned long delf = strtoul(substr, &end_p, 0);
    if (end_p == substr) {
        std::cout << "Invalid value '" << substr << "' in op distribution\n";
        usage();
        return 1;
    }

    end_p = argv[6];
    unsigned long node_count = strtoul(argv[6], &end_p, 0);
    if (end_p == argv[6]) {
        std::cout << "Invalid node count '" << argv[6] << "'\n";
        usage();
        return 1;
    }

    end_p = argv[7];
    unsigned long thread_count = strtoul(argv[7], &end_p, 0);
    if (end_p == argv[7]) {
        std::cout << "Invalid thread count '" << argv[7] << "'\n";
        usage();
        return 1;
    }

    timespec setup_start = clock_now();
    std::cout << "Linking..." << std::flush;
    std::map<uint32_t, std::string> hosts;

    uint32_t my_id = read_node_info(hosts, node_count);
    if (hosts.size() < node_count) {
        throw std::runtime_error("Fewer hosts exist than requested");
    }

    /* Calculate params */
    uint64_t base_tid = my_id * thread_count;
    uint64_t total_thrs = thread_count * node_count;
    uint64_t my_base_seed = BASE_SEED + base_tid;
    size_t max_items = key_max - key_min;
    /* Populate map up to the util ratio (floor'd) */
    long double util_d = util_rat * max_items;
    size_t total_prefill = (size_t) util_d;

    /* Create channels */
    loco::manager cm (hosts, my_id);
    loco::barrier bar ("bar", cm, hosts.size()); 
    loco::kvstore<uint64_t> kv("kv", cm, hosts.size(), max_items, thread_count);

    cm.wait_for_ready();
    kv.launch_tracker();

    /* Create threads */
    pthread_barrier_t local_bar;
    std::atomic<bool> bench_exit = false;
    int s = pthread_barrier_init(&local_bar, NULL, thread_count+1);
    std::vector<bench_thread_ctx> ctx_vec;
    std::vector<std::thread> bench_threads;
    ctx_vec.reserve(thread_count);
    for (size_t i = 0; i < thread_count; ++i) {
        ctx_vec.emplace_back(&kv, base_tid + i, total_thrs, my_base_seed + i, 
            &local_bar, wrf, rdf, delf, insf, &bench_exit, total_prefill,
            key_min, key_max, use_zipfian);
        bench_threads.emplace_back(bench_thread_ctx::bench_thread, &ctx_vec[i],
            base_tid);
    }

    bar.waiting();
    s = pthread_barrier_wait(&local_bar);
    assert(s == 0 || s == PTHREAD_BARRIER_SERIAL_THREAD);
    timespec setup_lat = clock_now() - setup_start;

    std::cout << "done.\nSetup took " << to_double(setup_lat)
                << " s\nPre-populating map..." << std::flush;
   
    // barrier before so that we know all threads are ready 
    s = pthread_barrier_wait(&local_bar);
    assert(s == 0 || s == PTHREAD_BARRIER_SERIAL_THREAD);
    bar.waiting();
    // barrier after so threads don't start early
    try_start_perf();
    s = pthread_barrier_wait(&local_bar);
    assert(s == 0 || s == PTHREAD_BARRIER_SERIAL_THREAD);

    std::cout << "done.\nBenchmarking..." << std::flush;
    s = nanosleep(&BENCH_DURATION, NULL);
    if (s != 0) {
        throw loco::sys_error(s, "sleep failed");
    }
    bench_exit.store(true);
 
    /* Join threads and collect stats */
    uint64_t read_succ, read_fail, write_succ, write_fail,
        del_succ, del_fail, ins_succ, ins_fail;
    read_succ = read_fail = write_succ = write_fail = del_succ = del_fail
        = ins_succ = ins_fail = 0;
    for (size_t i = 0; i < thread_count; ++i) {
        bench_threads[i].join();
        ctx_vec[i].aggregate_results(read_succ, read_fail, write_succ,
            write_fail, del_succ, del_fail, ins_succ, ins_fail);
    }
    size_t total_ops = read_succ + read_fail + write_succ + write_fail
        + ins_succ + ins_fail + del_succ + del_fail;

    bar.waiting();
    std::cout << "done.\n";

    /* Report results */
    std::cout << "PARAMS:\n";
    std::cout << "\tKey space: [" << key_min << ", " << key_max << "], "
        << key_max - key_min << " items\n";
    std::cout << "\tKey distribution: " << ((use_zipfian) ? "Zipfian" : "Uniform") << '\n';
    std::cout << "\tBench duration: " << to_double(BENCH_DURATION) << '\n';
    std::cout << "\tTarget util frac: " << util_rat << "\n";
    std::cout << "\tOp distribution: " << rdf << " reads:" << wrf << " writes:"
        << delf << " deletions:" << insf << " insertions\n\n";
    std::cout << "\tNode count: " << node_count;
    std::cout << "\tThread count: " << thread_count << "\n\n";

    std::cout << "RESULTS:\n";
    std::cout << "\tREADS -\n";
    if (rdf) {
        report_result(read_succ, read_fail, total_ops);
    } else {
        assert(read_succ == 0 && read_fail == 0);
        std::cout << "\t\t<none>\n\n";
    }
    std::cout << "\n\tWRITES -\n";
    if (wrf) {
        report_result(write_succ, write_fail, total_ops);
    } else {
        assert(write_succ == 0 && write_fail == 0);
        std::cout << "\t\t<none>\n\n";
    }
    std::cout << "\n\tINSERTIONS -\n";
    if (insf) {
        report_result(ins_succ, ins_fail, total_ops);
    } else {
        assert(ins_succ == 0 && ins_fail == 0);
        std::cout << "\t\t<none>\n\n";
    }
    std::cout << "\n\tDELETIONS -\n";
    if (delf) {
        report_result(del_succ, del_fail, total_ops);
    } else {
        assert(del_succ == 0 && del_fail == 0);
        std::cout << "\t\t<none>\n\n";
    }
    double bench_lat = to_double(BENCH_DURATION);
    double throughput = ((long double) total_ops) / bench_lat;
    std::cout << "\n\tTotal bench time: " << bench_lat << " s\n";
    std::cout << "\tThroughput: " << throughput << " ops/sec" << '\n';

    // print key freqs if that is enabled
    ctx_vec.clear();

    // machine-readable output for runner script
    std::cout << '\n' << bench_lat << ' ' << total_ops << std::endl;

    return 0;
}
