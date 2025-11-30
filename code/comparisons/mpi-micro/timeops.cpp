/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#include <time.h>
#include <cstdlib>
#include <cmath>
#include <utility>
#include <vector>
#include <cassert>
#include <system_error>
#include "timeops.h"

static inline std::system_error sys_error (int errnum, std::string what) {
        return std::system_error(errnum, std::generic_category(), what);
}

static const time_t BB = 1000000000;

inline static void _norm (timespec& x) {
	if (x.tv_nsec >= BB) {
		x.tv_sec += x.tv_nsec / BB;
		x.tv_nsec %= BB;
	}
	assert(x.tv_nsec < BB);
}

timespec operator+ (const timespec a, const timespec b) {
    timespec o = {a.tv_sec + b.tv_sec, a.tv_nsec + b.tv_nsec};
	_norm(o);
    return o;
}

timespec& operator+= (timespec& a, const timespec b) {
    a = a + b;
    return a;
}

timespec operator- (const timespec a, const timespec b) {
    timespec o = {a.tv_sec - b.tv_sec, 0}; // time_t is signed
    if (a.tv_nsec < b.tv_nsec) {
        o.tv_sec -= 1;
        o.tv_nsec = (a.tv_nsec + BB) - b.tv_nsec;
    } else {
        o.tv_nsec = a.tv_nsec - b.tv_nsec;
    }
    return o;
}

timespec operator* (const timespec a, unsigned m) {
    timespec o = {a.tv_sec * m, a.tv_nsec * m};
	_norm(o);
    return o;
}

double to_double (const timespec x) {
    double ret = (double) x.tv_sec;
    ret += ((double) x.tv_nsec) / (double) BB;
    return ret;
}

chrono_duration to_chrono (const timespec x) {
    std::chrono::nanoseconds ret {x.tv_nsec};
    ret += std::chrono::seconds {x.tv_sec};
    return ret;
}

timespec to_timespec (double x) {
    double i, f;
    f = std::modf(x, &i);
    return { (time_t) i, (long) (f * ((double)BB / 10)) };
}

double operator/ (const timespec a, const timespec b) {
    return to_double(a) / to_double(b);
}

bool operator== (const timespec a, const timespec b) {
    if (a.tv_sec != b.tv_sec)
        return false;
    else
        return (a.tv_nsec == b.tv_nsec);
}

bool operator!= (const timespec a, const timespec b) {
    return !(a == b);
}

bool operator< (const timespec a, const timespec b) {
    if (a.tv_sec < b.tv_sec)
        return true;
    else return (a.tv_sec == b.tv_sec && a.tv_nsec < b.tv_nsec);
}

bool operator> (const timespec a, const timespec b) {
    return !(a < b) && !(a == b);
}

#define TIMING_CLOCK CLOCK_MONOTONIC
timespec clock_now () {
    struct timespec nauu;
    int s = clock_gettime(TIMING_CLOCK, &nauu);
    if (s != 0) {
        throw sys_error(errno, "Error in clock_gettime");
    }
    return nauu;
}

void sleep_until (const timespec when) {
    int s = -1;
    do {
        s = clock_nanosleep(TIMING_CLOCK, TIMER_ABSTIME, &when, NULL);
    } while (s == EINTR);

    if (s != 0) throw sys_error(s, "Error in clock_nanosleep ");
}

std::pair<double, double>
mean_stdev (const std::vector<timespec>& data) {
	
	size_t count = 0;
	double S1 = 0.0;
	double S2 = 0.0;

	for (auto it = data.begin(); it != data.end(); ++it) {
		++count;
		double dubit = to_double(*it);
		S1 += dubit;
		S2 += dubit*dubit;
	}

	double mean = S1 / count;
	double stdev = std::sqrt( (S2/count) - (mean*mean) );

	return std::make_pair(mean, stdev);
}
