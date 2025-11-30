/*
*
* (c) 2025 Regents of the University of Colorado
*
*/
#pragma once
#include <chrono> 
#include "util.h"
typedef std::chrono::nanoseconds chrono_duration;

timespec operator+ (const timespec a, const timespec b);

timespec& operator+= (timespec& a, const timespec b);

timespec operator- (const timespec a, const timespec b);

timespec operator* (const timespec a, unsigned m);

double to_double (const timespec x);

timespec to_timespec (double x);

chrono_duration to_chrono (const timespec a);

double operator/ (const timespec a, const timespec b);

bool operator== (const timespec a, const timespec b);

bool operator!= (const timespec a, const timespec b);

bool operator< (const timespec a, const timespec b);

bool operator> (const timespec a, const timespec b);

#define TIMING_CLOCK CLOCK_MONOTONIC
timespec clock_now ();

void sleep_until(const timespec when);
#include <vector>

std::pair<double, double>
mean_stdev (const std::vector<timespec>& data);

