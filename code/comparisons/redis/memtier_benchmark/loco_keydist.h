//  Zipfian generator was created by Jinglei Ren on 12/7/14.
//  Copyright (c) 2014 Jinglei Ren <jinglei@ren.systems>.
#ifndef _LOCO_KEYDIST_H_
#define _LOCO_KEYDIST_H_

#include <cassert>
#include <cmath>
#include <cstdint>
#include <algorithm>
#include <random>
#include <absl/hash/internal/city.h>

//#define ZIPF_PRINT_KEYFREQS

namespace loco {

class KeyDist {
    public:
    virtual uint64_t operator()() = 0;
    virtual ~KeyDist() {}
};

class ZipfianDist : public KeyDist {

#ifdef ZIPF_PRINT_KEYFREQS
    std::map<uint64_t, size_t> key_freqs;
#endif
    std::mt19937_64 rng;
    std::uniform_real_distribution<double> rndist;
    uint64_t num_items_;
    uint64_t base_; /// Min number of items to generate

    // Computed parameters for generating the distribution
    double theta_, zeta_n_, eta_, alpha_, zeta_2_;
    uint64_t n_for_zeta_; /// Number of items used to compute zeta_n
    uint64_t last_value_;

    ///
    /// Compute the zeta constant needed for the distribution.
    /// Remember the number of items, so if it is changed, we can recompute zeta.
    ///
    void RaiseZeta(uint64_t num) {
        assert(num >= n_for_zeta_);
        zeta_n_ = Zeta(n_for_zeta_, num, theta_, zeta_n_);
        n_for_zeta_ = num;
    }

    double Eta() {
        return (1 - std::pow(2.0 / num_items_, 1 - theta_)) /
            (1 - zeta_2_ / zeta_n_);
    }

    ///
    /// Calculate the zeta constant needed for a distribution.
    /// Do this incrementally from the last_num of items to the cur_num.
    /// Use the zipfian constant as theta. Remember the new number of items
    /// so that, if it is changed, we can recompute zeta.
    ///
    static double Zeta(uint64_t last_num, uint64_t cur_num,
                     double theta, double last_zeta) {
        double zeta = last_zeta;
        for (uint64_t i = last_num + 1; i <= cur_num; ++i) {
          zeta += 1 / std::pow(i, theta);
        }
        return zeta;
    }

    static double Zeta(uint64_t num, double theta) {
        return Zeta(0, num, theta, 0);
    }
    
    inline double RandomDouble () {
        return rndist(rng);
    }

    public:
    constexpr static const double kZipfianConst = 0.99;
    static const uint64_t kMaxNumItems = (UINT64_MAX >> 24);

    ZipfianDist(uint64_t seed, uint64_t min, uint64_t max,
                   double zipfian_const = kZipfianConst) :
      rng(seed), rndist(0.0, 1.0),
      num_items_(max - min + 1), base_(min), theta_(zipfian_const),
      zeta_n_(0), n_for_zeta_(0) 
    {
        assert(num_items_ >= 2 && num_items_ < kMaxNumItems);
        zeta_2_ = Zeta(2, theta_);
        alpha_ = 1.0 / (1.0 - theta_);
        RaiseZeta(num_items_);
        eta_ = Eta();

        Next();
    }
    
    ZipfianDist() : ZipfianDist(0xdeadbeef, 0, 2) {}

    inline uint64_t Next(uint64_t num) {
      assert(num >= 2 && num < kMaxNumItems);

      if (num > n_for_zeta_) { // Recompute zeta_n and eta
        RaiseZeta(num);
        eta_ = Eta();
      }
      
      double u = RandomDouble();
      double uz = u * zeta_n_;
      
      if (uz < 1.0) {
        return last_value_ = 0;
      }
      
      if (uz < 1.0 + std::pow(0.5, theta_)) {
        return last_value_ = 1;
      }

      uint64_t rval = 
          last_value_ = base_ + num * std::pow(eta_ * u - eta_ + 1, alpha_);

#ifdef ZIPF_PRINT_KEYFREQS
      auto f_it = key_freqs.find(rval);
      if (f_it == key_freqs.end()) {
          key_freqs.try_emplace(rval, 1);
      } else {
          f_it->second++;
      }
#endif
      return rval;
    }

#ifdef ZIPF_PRINT_KEYFREQS
    // from https://stackoverflow.com/questions/5056645/sorting-stdmap-using-value
    template<typename A, typename B>
    static std::pair<B,A> flip_pair(const std::pair<A,B> &p)
    {
        return std::pair<B,A>(p.second, p.first);
    }

    std::string print_key_freqs(size_t limit, size_t total_keys) {
        // sort by frequency
        std::multimap<size_t, uint64_t> freq_keys;
        std::transform(key_freqs.begin(), key_freqs.end(), 
                std::inserter(freq_keys, freq_keys.begin()), 
                flip_pair<uint64_t, size_t>);

        std::string ret;
        size_t i = 0;
        auto it = freq_keys.rbegin();
        while (it != freq_keys.rend() && i < limit) {
            double freq = (double) it->first / total_keys;
            ret += std::to_string(it->second);
            ret += ' ';
            ret += std::to_string(it->first);
            ret += ' ';
            ret += std::to_string(freq);
            ret += '\n';

            ++it;
            ++i;
        }
        
        return ret;
    }
#endif

    uint64_t Next() { return Next(num_items_); }

    uint64_t operator() () {
        uint64_t k = Next();
        return (absl::hash_internal::CityHash64((char *)&k, sizeof(k)) % num_items_) + base_;
    }

    void set_seed(uint64_t s) {
        rng.seed(s);
    }
};

class UniformDist : public KeyDist {
    std::mt19937_64 rng;
    std::uniform_int_distribution<uint64_t> rndist;

    public:
    UniformDist (uint64_t seed, uint64_t min, uint64_t max) : 
        rng(seed), rndist(min, max) {}

    uint64_t operator()() {
        return rndist(rng);
    }
};


} // namespace loco

#endif // _LOCO_KEYDIST_H_
