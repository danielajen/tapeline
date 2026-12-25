# hotpath

C++20 and CUDA benchmarks of structures relevant to a streaming hot path. They are
standalone and are not wired into the Tapeline services.

    c++ -std=c++20 -O3 -march=native -pthread hotpath.cpp -o hotpath && ./hotpath

| Path | Baseline | Optimized | Speedup |
|---|---|---|---|
| Thread hand-off | bounded mutex queue, 7.0-10.7 M events/s | lock-free SPSC ring, 116-312 M events/s | 12-29x |
| Voluntary context switches | 4,880-51,032 per 5M events | 1 per 5M events | 99.9%+ fewer |
| Ordered state update | `std::map`, 39-47 ns/event | sorted vector, 20-23 ns/event | 1.8-2.2x |

Ranges cover 10 invocations, each the median of 7 runs over 5M synthetic events.
Hardware: 2-vCPU cloud VM, Intel Xeon @ 2.30GHz, g++ 13.3. Hand-off numbers vary
with the scheduler, so the low end is the one to quote.

- The ring uses acquire/release atomics, pads the two indices onto separate
  cache lines, and caches the other side's index to avoid coherence traffic.
- Context switches come from `getrusage`. A contended mutex parks the thread in
  the kernel through a futex; the ring never blocks, so the kernel stays out of
  the way.
- The vector keeps the most-updated keys at the back, so scans and shifts are
  short and contiguous. Synthetic updates cluster there; a uniform key
  distribution would favour the map.
- Each run checks that the ring delivers every event intact and that both state
  stores agree. A 200K-event build ran under ThreadSanitizer with no reports.

## GPU window aggregation

`gpu_windows.cu` computes count, volume, notional, low and high for 4,096
time windows over 33.5M synthetic events. Open `gpu_windows.ipynb` in Colab with
a T4 runtime to reproduce it.

| Version | Time | Throughput |
|---|---|---|
| CPU, one thread | 95-97 ms | 0.35 G events/s |
| GPU, array of structs, five global atomics per event | 112 ms | 0.30 G events/s |
| GPU, struct of arrays, five global atomics per event | 112 ms | 0.30 G events/s |
| GPU, struct of arrays, batched per thread | **1.8 ms** | **18.8 G events/s** |

Tesla T4, CUDA 13.0, medians of 20 runs, three invocations. Every kernel is
checked for an exact match with the CPU result on every run.

- Changing the memory layout alone did nothing. Time-ordered events mean
  thousands of threads hit the same window at once, so atomic contention was the
  bottleneck, and the naive kernels were slower than one CPU thread.
- The batched kernel aggregates up to 128 events per thread in registers and
  only issues atomics when its window changes. Threads stride by the block size
  so loads stay coalesced.
- The kernel alone is about 54x faster than the one CPU thread. Copying the
  three columns over takes 32.6 ms from pinned memory (89-93 ms pageable), so
  end to end the advantage is about 2.8x. Transfer is the next bottleneck.
