/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include "pthread.h"
#include "time.h"
#include "loco.h"
#include "barrier.h"
#include "node_info.h"
#include "timeops.h"
#include <map>
#include <vector>
#include <cstring>
#include <cmath>

using namespace loco;

struct logger_param {
    std::ofstream* logfile;
    std::vector<double>* d_buf;
    std::vector<double>* v_buf;
    pthread_mutex_t* buf_lk;
    pthread_barrier_t* local_start_bar;
    const timespec* period;
};

void log_values(logger_param* LP, double d, double v) {
    int s = pthread_mutex_lock(LP->buf_lk);
    if (s != 0) throw std::runtime_error("Could not lock buf lock");
    LP->d_buf->push_back(d);
    LP->v_buf->push_back(v);
    pthread_mutex_unlock(LP->buf_lk);
}

size_t write_logged_values(logger_param* LP, size_t start) {
    int s = pthread_mutex_lock(LP->buf_lk);
    double *d_bufbuf, *v_bufbuf, t_bufbuf;
    if (s != 0) throw std::runtime_error("Could not lock buf lock");

    // copy off values to be written
    size_t wrlen = LP->d_buf->size() - start;
    if (wrlen > 8192) throw std::runtime_error("Egregious buffer lag");
    size_t wrlen_bytes = wrlen * sizeof(double);
    d_bufbuf = (double*) alloca(wrlen_bytes * 3);
    v_bufbuf = &d_bufbuf[wrlen];
    memcpy(d_bufbuf, LP->d_buf->data() + start, wrlen_bytes);
    memcpy(v_bufbuf, LP->v_buf->data() + start, wrlen_bytes);
    
    pthread_mutex_unlock(LP->buf_lk);
    
    // write values to file
    for (size_t i = 0; i < wrlen; ++i) {
        *(LP->logfile) << d_bufbuf[i] << ", " << v_bufbuf[i] << '\n';
    }
    *(LP->logfile) << std::flush;

    return wrlen;
}

void* logger_thread(void* LP_v) {
    logger_param* LP = (logger_param*) LP_v;

    // sync with local power|control loop
    pthread_barrier_wait(LP->local_start_bar);
    
    size_t wr_idx = 0; // index of first value in the buffer not yet written out
    while (true) { // canceled by master when test finishes
        int s = nanosleep(LP->period, NULL);
        if (s != 0) throw std::runtime_error("can't sleep!");
        pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, NULL);
        wr_idx += write_logged_values(LP, wr_idx);
        pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, NULL);
    }
    return NULL;
}

struct pow_state {
    double ihist[2];
    double ohist[2];
    double vref;
    loco::owned_var<double>* sst_d;

    pow_state (uint32_t ctl_id, uint32_t pow_id, double vr,
            manager& cm) : ihist(), ohist(), vref(vr) {
        assert(pow_id != ctl_id);
        sst_d = new loco::owned_var<double>("d_"+ std::to_string(pow_id),
                 ctl_id, cm, channel::expect_num(1));
    }

    ~pow_state () { delete sst_d; }
};

struct power_param {
    pow_state& pst;
    sst_var<double>* v_out;
    uint32_t ctl_id;

    double a_1_1;
    double a_1_2;
    double a_1_3;
    double b_1_2;
    double b_1_3;

    const timespec* period;
    
    barrier* net_bar;

    unsigned max_tick;

    logger_param* LP;
};

void power_loop (power_param* p) {
    unsigned tick = 0;
    timespec next_wake;

    // synchronize with controller
    p->net_bar->waiting();
    // synchronize with logger
    pthread_barrier_wait(p->LP->local_start_bar);

    do {
        // calculate next wake point
        int s = clock_gettime(CLOCK_MONOTONIC, &next_wake);
        if (s != 0) throw std::runtime_error("Error getting time!");
        next_wake += *p->period;

        // calculate new output
        double d_new = p->pst.sst_d->load();
        double v_new = -p->b_1_2*p->pst.ohist[0] - p->b_1_3*p->pst.ohist[1] + p->a_1_1*d_new
                + p->a_1_2*p->pst.ihist[0] + p->a_1_3*p->pst.ihist[1];

        // broadcast output
        p->v_out->store_mine(v_new);
        p->v_out->push_broadcast();

        // update previous values
        p->pst.ihist[1] = p->pst.ihist[0];
        p->pst.ihist[0] = d_new;
        
        p->pst.ohist[1] = p->pst.ohist[0];
        p->pst.ohist[0] = v_new;

        log_values(p->LP, d_new, v_new);

        // wait until wake point
        s = clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &next_wake, NULL);
        if (s != 0) throw std::runtime_error("can't sleep!");
    } while (++tick < p->max_tick);

    // wait for other node to finish
    p->net_bar->waiting(); 
}

struct control_param {
    sst_var<double>* v_in;
    std::map<uint32_t, pow_state*> pstates;
    std::vector<uint32_t> pow_ids;

    double a_2_1;
    double a_2_2;
    double a_2_3;
    double b_2_2;
    double b_2_3;
    double Vref;

    const timespec* period;
    
    barrier* net_bar;

    unsigned max_tick;

    logger_param* LP;
};

void control_loop (control_param* p) {
    unsigned tick = 0;
    timespec wake, next_wake;

    // synchronize with power stage
    p->net_bar->waiting();
    // synchronize with logger
    pthread_barrier_wait(p->LP->local_start_bar);
    do {
        // calculate next wake point
        int s = clock_gettime(CLOCK_MONOTONIC, &wake);
        if (s != 0) throw std::runtime_error("Error getting time!");
        next_wake = wake + *p->period;

        // calculate new output
        double v_tot = 0.0;
        for (uint32_t id : p->pow_ids) {
            pow_state* pst = p->pstates.at(id);
            double v_new = p->v_in->at(id);
            v_tot += v_new;
            double e_new = pst->vref - v_new;
            double d_new = -p->b_2_2*pst->ohist[0] - p->b_2_3*pst->ohist[1] + p->a_2_1*e_new
                    + p->a_2_2*pst->ihist[0] + p->a_2_3*pst->ihist[1];
            double d_clip = ((d_new < 0) ? 0 : ((d_new > 1) ? 1 : d_new)); // d' in original eqn

            // broadcast output
            pst->sst_d->store(d_clip);
            pst->sst_d->push_broadcast();

            // update previous values
            pst->ohist[1] = pst->ohist[0];
            pst->ohist[0] = d_new;

            pst->ihist[1] = pst->ihist[0];
            pst->ihist[0] = e_new;
        }
        log_values(p->LP, 0.0, v_tot);

        // wait until wake point
        s = clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &next_wake, NULL);
        if (s != 0) throw std::runtime_error("can't sleep!");
    } while (++tick < p->max_tick);

    // wait for other node to finish
    p->net_bar->waiting(); 
}

// control parameters
const unsigned LOG_PERIOD_FACTOR = 32; // logger sleep period is loop period * this

const timespec TEST_DURATION = {10, 0};
const double A[2][3] = { 
    {0.0145, 0.0250, 0.0105},
    {2.1247, -4.1996, 2.0752}
};
const double mynan = std::numeric_limits<double>::signaling_NaN();
const double B[2][3] = {
    {mynan, -1.9959, 0.9969},
    {mynan, -1.1634, 0.1634}
};

const double VREF = 20.0;


void usage() {
    std::cout << "Usage: ./power_controller <sleep ns> <ctl | pow> [<max node>]\n";
} 

int main (int argc, char** argv) {

    // parse args
    bool controller = false;
    if (argc > 4 || argc < 3) { 
        usage();
        return 1;
    }
        
    timespec period = {0, strtol(argv[1], NULL, 10)};
    if (!period.tv_nsec) {
        std::cout << "Invalid sleep time \"" << argv[1] << "\"\n";
        usage();
        return 1;
    }

    if (std::strcmp(argv[2], "ctl") == 0) {
        controller = true;
    } else if (std::strcmp(argv[2], "pow") != 0) {
        usage();
        return 1;
    }

    unsigned max_node = 0; // 0 means no max
    if (argc == 4) {
        max_node = std::strtoul(argv[3], NULL, 10);
        if (!max_node) {
            std::cout << "Invalid max node \"" << argv[3] << "\" (leave empty for no max)\n";
            usage();
            return 1;
        }
    }

    // setup network
    std::cout << "Linking..." << std::flush;
    std::map<uint32_t, string> node_addrs;
    uint32_t myid = read_node_info(node_addrs, max_node);
    size_t num_remotes = node_addrs.size() - 1;

    manager CM (node_addrs, myid);

    sst_var<double> sst_v("v", CM, channel::expect_num(num_remotes));
    std::map<uint32_t, pow_state*> pstates;
    double ivr = VREF / (double) (node_addrs.size()-1);
    if (controller) {
        for (auto& naddr : node_addrs) {
            if (naddr.first != myid)
                pstates[naddr.first] = new pow_state(myid, naddr.first, ivr, CM);
        }
    } else {
        pstates[myid] = new pow_state(0, myid, ivr, CM);
    }

    barrier bar_bar("bar", CM, node_addrs.size());

    CM.wait_for_ready();
    std::cout << "done.\nStarting logger..." << std::flush;
    
    unsigned max_tick = (unsigned) std::floor(TEST_DURATION / period);

    // setup logger
    std::vector<double> d_buf;
    d_buf.reserve(max_tick + 64);
    std::vector<double> v_buf;
    v_buf.reserve(max_tick + 64);
    pthread_mutex_t buf_lk;
    int s = pthread_mutex_init(&buf_lk, NULL);
    if (s != 0) throw std::runtime_error("Error creating buf lock!");
    pthread_barrier_t local_start_bar;
    s = pthread_barrier_init(&local_start_bar, NULL, 2);
    if (s != 0) throw std::runtime_error("Error creating local bar!");
    timespec log_period = period * LOG_PERIOD_FACTOR;
    std::ofstream ofs;
    logger_param LP = {
        .logfile = &ofs,
        .d_buf = &d_buf,
        .v_buf = &v_buf,
        .buf_lk = &buf_lk,
        .local_start_bar = &local_start_bar,
        .period = &log_period
    };

    pthread_t logger;
    s = pthread_create(&logger, NULL, logger_thread, (void*) &LP);
    if (s != 0) throw std::runtime_error("Error creating logger thread!");
    std::cout << "done.\n";

    if (controller) {
        assert(myid == 0 && "Controller must be node 0!");
        LP.logfile->open("ctl.log");
        std::vector<uint32_t> pow_ids;
        for (const auto& node : node_addrs) 
            if (node.first != (uint32_t) myid) pow_ids.push_back(node.first);
        control_param CP = {
            .v_in = &sst_v,
            .pstates = pstates,
            .pow_ids = pow_ids,
            .a_2_1 = A[1][0],
            .a_2_2 = A[1][1],
            .a_2_3 = A[1][2],
            .b_2_2 = B[1][1],
            .b_2_3 = B[1][2],
            .Vref = VREF,
            .period = &period,
            .net_bar = &bar_bar,
            .max_tick = max_tick,
            .LP = &LP
        };
        std::cout << "Running control loop..." << std::flush;
        control_loop(&CP);
    } else {
        LP.logfile->open("pow.log");
        power_param PP = {
            .pst = *pstates.at(myid),
            .v_out = &sst_v,
            .ctl_id = 0,
            .a_1_1 = A[0][0],
            .a_1_2 = A[0][1],
            .a_1_3 = A[0][2],
            .b_1_2 = B[0][1],
            .b_1_3 = B[0][2],
            .period = &period,
            .net_bar = &bar_bar,
            .max_tick = max_tick,
            .LP = &LP
        };
        PP.pst = *pstates.at(myid);
        std::cout << "Running power loop..." << std::flush;
        power_loop(&PP);
    }
    std::cout << "done.\nReaping log thread..." << std::flush;
    
    s = pthread_cancel(logger);
    if (s != 0) throw std::runtime_error("Error canceling thread!");
    s = pthread_join(logger, NULL);
    if (s != 0) throw std::runtime_error("Error reaping logger!");
    *(LP.logfile) << std::flush;
    LP.logfile->close();
    std::cout << "done.\n" << std::flush;

    for (auto& kv : pstates) {
        delete kv.second;
    }

    return 0;
}



