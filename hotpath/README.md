# hotpath

C++20 benchmark of two structures relevant to a streaming hot path. It is a
standalone benchmark and is not wired into the Tapeline services.

    c++ -std=c++20 -O3 -march=native -pthread hotpath.cpp -o hotpath && ./hotpath

| Path | Baseline | Optimized | Speedup |
|---|---|---|---|
| Thread hand-off | bounded mutex queue, 5.9-10.7 M events/s | lock-free SPSC ring, 116-295 M events/s | 12-30x |
| Ordered state update | `std::map`, 39-51 ns/event | sorted vector, 22-25 ns/event | 1.7-2.0x |

Ranges cover 10 invocations, each the median of 7 runs over 5M synthetic events.
Hardware: 2-vCPU cloud VM, Intel Xeon @ 2.30GHz, g++ 13.3. Hand-off numbers vary
with the scheduler, so the low end is the one to quote.

- The ring uses acquire/release atomics, pads the two indices onto separate
  cache lines, and caches the other side's index to avoid coherence traffic.
- The vector keeps the most-updated keys at the back, so scans and shifts are
  short and contiguous. Synthetic updates cluster there; a uniform key
  distribution would favour the map.
- Each run checks that the ring delivers every event intact and that both state
  stores agree. A 200K-event build ran under ThreadSanitizer with no reports.
