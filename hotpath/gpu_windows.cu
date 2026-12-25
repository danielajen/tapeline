// gpu_windows: CUDA benchmark of keyed window aggregation, the shape of work
// Tapeline's stream tier does (count, volume, notional, low, high per window).
//
//   nvcc -O3 -std=c++17 gpu_windows.cu -o gpu_windows && ./gpu_windows
//
// Three kernels compute the same answer over time-ordered events:
//   aos      array of structs, five global atomics per event
//   soa      struct of arrays, five global atomics per event
//   batched  struct of arrays, each thread aggregates privately and only
//            touches global memory when its window changes
// All values are integers, so every kernel must match the CPU result exactly.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <vector>

#define CHECK(x)                                                        \
  do {                                                                  \
    cudaError_t err_ = (x);                                             \
    if (err_ != cudaSuccess) {                                          \
      std::printf("CUDA error %s:%d %s\n", __FILE__, __LINE__,          \
                  cudaGetErrorString(err_));                            \
      std::exit(1);                                                     \
    }                                                                   \
  } while (0)

typedef unsigned long long u64;

struct Event { int64_t ts; int32_t window; uint32_t price; uint32_t size; uint32_t pad[3]; };  // 32 bytes
struct Agg { u64 count, volume, notional; uint32_t low, high; };

static const int kEvents = 1 << 25;
static const int kWindows = 4096;
static const int kBlock = 256;
static const int kPerThread = 128;

__device__ inline void flush(Agg* out, int w, u64 n, u64 vol, u64 notional, uint32_t lo, uint32_t hi) {
  atomicAdd(&out[w].count, n);
  atomicAdd(&out[w].volume, vol);
  atomicAdd(&out[w].notional, notional);
  atomicMin(&out[w].low, lo);
  atomicMax(&out[w].high, hi);
}

__global__ void aos(const Event* ev, int n, Agg* out) {
  const int i = blockIdx.x * blockDim.x + threadIdx.x;
  if (i >= n) return;
  const uint32_t p = ev[i].price, s = ev[i].size;
  flush(out, ev[i].window, 1, s, (u64)p * s, p, p);
}

__global__ void soa(const int* win, const uint32_t* price, const uint32_t* size, int n, Agg* out) {
  const int i = blockIdx.x * blockDim.x + threadIdx.x;
  if (i >= n) return;
  const uint32_t p = price[i], s = size[i];
  flush(out, win[i], 1, s, (u64)p * s, p, p);
}

// Threads stride by the block size, so neighbours read adjacent addresses and
// loads stay coalesced. Events are time-ordered, so a window changes rarely.
__global__ void batched(const int* win, const uint32_t* price, const uint32_t* size, int n, Agg* out) {
  int i = blockIdx.x * (kBlock * kPerThread) + threadIdx.x;
  if (i >= n) return;
  int w = win[i];
  u64 cnt = 0, vol = 0, notional = 0;
  uint32_t lo = 0xffffffffu, hi = 0;
  for (int k = 0; k < kPerThread && i < n; ++k, i += kBlock) {
    const int wi = win[i];
    if (wi != w) {
      flush(out, w, cnt, vol, notional, lo, hi);
      w = wi; cnt = vol = notional = 0; lo = 0xffffffffu; hi = 0;
    }
    const uint32_t p = price[i], s = size[i];
    ++cnt; vol += s; notional += (u64)p * s;
    lo = p < lo ? p : lo; hi = p > hi ? p : hi;
  }
  flush(out, w, cnt, vol, notional, lo, hi);
}

typedef std::chrono::steady_clock Clock;
static double ms(Clock::time_point t) { return std::chrono::duration<double, std::milli>(Clock::now() - t).count(); }
static double median(std::vector<double> v) { std::sort(v.begin(), v.end()); return v[v.size() / 2]; }
static void clear(std::vector<Agg>& a) { for (auto& x : a) { x.count = x.volume = x.notional = 0; x.low = 0xffffffffu; x.high = 0; } }

template <class F>
double timed(const char* name, F launch, Agg* d_out, const std::vector<Agg>& zero, const std::vector<Agg>& want) {
  std::vector<double> t;
  std::vector<Agg> got(kWindows);
  for (int r = 0; r < 21; ++r) {
    CHECK(cudaMemcpy(d_out, zero.data(), kWindows * sizeof(Agg), cudaMemcpyHostToDevice));
    CHECK(cudaDeviceSynchronize());
    const auto t0 = Clock::now();
    launch();
    CHECK(cudaDeviceSynchronize());
    if (r) t.push_back(ms(t0));  // the first launch is warm-up
    CHECK(cudaMemcpy(got.data(), d_out, kWindows * sizeof(Agg), cudaMemcpyDeviceToHost));
    if (std::memcmp(got.data(), want.data(), kWindows * sizeof(Agg)) != 0) {
      std::printf("FAIL: %s does not match the CPU result\n", name);
      std::exit(1);
    }
  }
  const double m = median(t);
  std::printf("%-22s %9.3f ms  %8.2f G events/s\n", name, m, kEvents / m / 1e6);
  return m;
}

int main() {
  cudaDeviceProp prop;
  CHECK(cudaGetDeviceProperties(&prop, 0));
  std::printf("%s, %d events, %d windows, medians of 20 runs\n", prop.name, kEvents, kWindows);

  std::mt19937 rng(42);
  std::vector<Event> ev(kEvents);
  std::vector<int> win(kEvents);
  std::vector<uint32_t> price(kEvents), size(kEvents);
  for (int i = 0; i < kEvents; ++i) {
    win[i] = (int)((int64_t)i * kWindows / kEvents);
    price[i] = 6000000 + rng() % 10000;
    size[i] = 1 + rng() % 1000;
    ev[i] = Event{i, win[i], price[i], size[i], {0, 0, 0}};
  }

  std::vector<Agg> zero(kWindows), want(kWindows);
  clear(zero);
  std::vector<double> cpu;
  for (int r = 0; r < 5; ++r) {
    clear(want);
    const auto t0 = Clock::now();
    for (int i = 0; i < kEvents; ++i) {
      Agg& a = want[win[i]];
      ++a.count; a.volume += size[i]; a.notional += (u64)price[i] * size[i];
      a.low = std::min(a.low, price[i]); a.high = std::max(a.high, price[i]);
    }
    cpu.push_back(ms(t0));
  }
  const double c = median(cpu);
  std::printf("%-22s %9.3f ms  %8.2f G events/s\n", "cpu, one thread", c, kEvents / c / 1e6);

  Event* d_ev; int* d_win; uint32_t *d_price, *d_size; Agg* d_out;
  const size_t col = (size_t)kEvents * 4;
  CHECK(cudaMalloc(&d_ev, (size_t)kEvents * sizeof(Event)));
  CHECK(cudaMalloc(&d_win, col)); CHECK(cudaMalloc(&d_price, col)); CHECK(cudaMalloc(&d_size, col));
  CHECK(cudaMalloc(&d_out, kWindows * sizeof(Agg)));
  CHECK(cudaMemcpy(d_ev, ev.data(), (size_t)kEvents * sizeof(Event), cudaMemcpyHostToDevice));
  CHECK(cudaMemcpy(d_win, win.data(), col, cudaMemcpyHostToDevice));
  CHECK(cudaMemcpy(d_price, price.data(), col, cudaMemcpyHostToDevice));
  CHECK(cudaMemcpy(d_size, size.data(), col, cudaMemcpyHostToDevice));

  const int per_event = (kEvents + kBlock - 1) / kBlock;
  const int per_batch = (kEvents + kBlock * kPerThread - 1) / (kBlock * kPerThread);
  const double a = timed("gpu aos", [&] { aos<<<per_event, kBlock>>>(d_ev, kEvents, d_out); CHECK(cudaGetLastError()); }, d_out, zero, want);
  const double s = timed("gpu soa", [&] { soa<<<per_event, kBlock>>>(d_win, d_price, d_size, kEvents, d_out); CHECK(cudaGetLastError()); }, d_out, zero, want);
  const double b = timed("gpu soa batched", [&] { batched<<<per_batch, kBlock>>>(d_win, d_price, d_size, kEvents, d_out); CHECK(cudaGetLastError()); }, d_out, zero, want);

  // Moving the data often costs more than the kernel, so report it too.
  void* pinned;
  CHECK(cudaMallocHost(&pinned, col));
  std::memcpy(pinned, price.data(), col);
  std::vector<double> tp, tq;
  for (int r = 0; r < 10; ++r) {
    auto t0 = Clock::now(); CHECK(cudaMemcpy(d_price, price.data(), col, cudaMemcpyHostToDevice)); CHECK(cudaDeviceSynchronize()); tp.push_back(ms(t0));
    t0 = Clock::now(); CHECK(cudaMemcpy(d_price, pinned, col, cudaMemcpyHostToDevice)); CHECK(cudaDeviceSynchronize()); tq.push_back(ms(t0));
  }
  const double xp = 3 * median(tp), xq = 3 * median(tq);
  std::printf("copy 3 columns: pageable %.1f ms, pinned %.1f ms\n", xp, xq);
  std::printf("batched vs aos %.1fx, vs soa %.1fx, vs cpu %.1fx (kernel only), %.1fx (with pinned copy)\n", a / b, s / b, c / b, c / (b + xq));
  return 0;
}
