# hotpath

C++20 benchmark of two structures relevant to a streaming hot path. It is a
standalone benchmark and is not wired into the Tapeline services.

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
