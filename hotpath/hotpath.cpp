// hotpath: C++20 benchmark of two structures on Tapeline's hot path.
//   1. Event hand-off between threads: mutex queue vs lock-free SPSC ring
//   2. Ordered keyed state: std::map vs contiguous sorted vector
// Build: c++ -std=c++20 -O3 -march=native -pthread hotpath.cpp -o hotpath
// Every optimized version is checked against the baseline before timing counts.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <thread>
#include <vector>
#include <sys/resource.h>

using Clock = std::chrono::steady_clock;
static constexpr std::size_t kLine = 128;  // Apple silicon uses 128-byte lines

struct Event { std::int64_t key; std::int64_t value; };  // value 0 = delete

// Single producer, single consumer. Each side caches the other's index, so the
// shared cache line is only touched when the ring looks full or empty.
template <class T, std::size_t N>
class SpscRing {
  static_assert((N & (N - 1)) == 0, "N must be a power of two");
  alignas(kLine) std::atomic<std::size_t> head_{0};
  std::size_t tail_cache_{0};
  alignas(kLine) std::atomic<std::size_t> tail_{0};
  std::size_t head_cache_{0};
  alignas(kLine) T buf_[N];
 public:
  bool push(const T& v) {
    const auto t = tail_.load(std::memory_order_relaxed);
    if (t - head_cache_ == N) {
      head_cache_ = head_.load(std::memory_order_acquire);
      if (t - head_cache_ == N) return false;
    }
    buf_[t & (N - 1)] = v;
    tail_.store(t + 1, std::memory_order_release);
    return true;
  }
  bool pop(T& v) {
    const auto h = head_.load(std::memory_order_relaxed);
    if (h == tail_cache_) {
      tail_cache_ = tail_.load(std::memory_order_acquire);
      if (h == tail_cache_) return false;
    }
    v = buf_[h & (N - 1)];
    head_.store(h + 1, std::memory_order_release);
    return true;
  }
};

class MutexQueue {
  std::mutex m_; std::deque<Event> q_;
 public:
  bool push(const Event& e) {
    std::lock_guard l(m_);
    if (q_.size() >= 65536) return false;
    q_.push_back(e); return true;
  }
  bool pop(Event& e) {
    std::lock_guard l(m_);
    if (q_.empty()) return false;
    e = q_.front(); q_.pop_front(); return true;
  }
};

struct MapState {
  std::map<std::int64_t, std::int64_t> m;
  void apply(const Event& e) { if (e.value) m[e.key] = e.value; else m.erase(e.key); }
  std::int64_t top() const { return m.empty() ? 0 : m.rbegin()->first; }
};

struct FlatState {  // largest key at the back, where updates concentrate
  std::vector<Event> v;
  void apply(const Event& e) {
    auto it = v.end();
    while (it != v.begin() && (it - 1)->key >= e.key) --it;
    const bool hit = it != v.end() && it->key == e.key;
    if (e.value) { if (hit) it->value = e.value; else v.insert(it, e); }
    else if (hit) v.erase(it);
  }
  std::int64_t top() const { return v.empty() ? 0 : v.back().key; }
};

// Voluntary context switches: times a thread gave up its core to wait.
long switches() { rusage u{}; getrusage(RUSAGE_SELF, &u); return u.ru_nvcsw; }

template <class Q>
double handoff(Q& q, const std::vector<Event>& ev, std::vector<double>& ctx) {
  std::int64_t want = 0, got = 0;
  for (auto& e : ev) want += e.key ^ e.value;
  const long c0 = switches();
  const auto t0 = Clock::now();
  std::thread producer([&] { for (auto& e : ev) while (!q.push(e)) std::this_thread::yield(); });
  Event e;
  for (std::size_t i = 0; i < ev.size(); ++i) {
    while (!q.pop(e)) std::this_thread::yield();
    got += e.key ^ e.value;
  }
  producer.join();
  const double s = std::chrono::duration<double>(Clock::now() - t0).count();
  ctx.push_back(static_cast<double>(switches() - c0));
  if (got != want) { std::puts("FAIL: hand-off lost or corrupted events"); std::exit(1); }
  return ev.size() / s / 1e6;
}

template <class S>
double replay(const std::vector<Event>& ev, std::uint64_t& sum) {
  S s; sum = 0;
  const auto t0 = Clock::now();
  for (auto& e : ev) { s.apply(e); sum = sum * 31 + static_cast<std::uint64_t>(s.top()); }
  return std::chrono::duration<double, std::nano>(Clock::now() - t0).count() / ev.size();
}

double median(std::vector<double> v) { std::sort(v.begin(), v.end()); return v[v.size() / 2]; }

int main() {
  constexpr std::size_t n = 5'000'000;
  std::mt19937_64 rng(42);
  std::geometric_distribution<int> depth(0.08);  // synthetic: updates cluster near the top
  std::vector<Event> ev(n);
  for (auto& e : ev) e = {100000 - std::min(depth(rng), 999), (rng() % 4) ? std::int64_t(1 + rng() % 1000) : 0};

  std::vector<double> mq, ring, mp, flat, mq_ctx, ring_ctx;
  for (int r = 0; r < 7; ++r) {
    MutexQueue a; mq.push_back(handoff(a, ev, mq_ctx));
    auto b = std::make_unique<SpscRing<Event, 65536>>(); ring.push_back(handoff(*b, ev, ring_ctx));
    std::uint64_t x, y;
    mp.push_back(replay<MapState>(ev, x));
    flat.push_back(replay<FlatState>(ev, y));
    if (x != y) { std::puts("FAIL: state mismatch"); return 1; }
  }
  std::printf("events %zu, 7 runs, medians\n", n);
  std::printf("hand-off  mutex queue %7.1f M/s   spsc ring   %7.1f M/s   %.1fx\n", median(mq), median(ring), median(ring) / median(mq));
  std::printf("switches  mutex queue %7.0f       spsc ring   %7.0f\n", median(mq_ctx), median(ring_ctx));
  std::printf("state     std::map    %7.1f ns/ev  flat vector %7.1f ns/ev  %.1fx\n", median(mp), median(flat), median(mp) / median(flat));
}
