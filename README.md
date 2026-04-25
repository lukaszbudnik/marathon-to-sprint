# Marathon to Sprint

A journey through producer-consumer patterns in Java, evolving from naive sequential simulations to high-performance, ordered parallel systems.

This project explores the challenges of **Ordered Parallelism**: the ability to process items concurrently across multiple cores while guaranteeing that the final results (the "commits") are applied in the exact same order they were produced. 

### The Evolution Stages
We move step-by-step through the following architectural stages:
1. **Basics:** From single-threaded sequential logic to a decoupled two-threaded producer-consumer model.
2. **Naive Parallelism:** Introducing multiple consumers to "drain fast," which maximizes throughput but breaks ordering.
3. **The Sequencer:** Restoring order using a Reorder Buffer, ensuring that even if Item B finishes before Item A, the system waits for A before committing B.
4. **The Virtual Thread Sprint:** Leveraging Java 21+ Virtual Threads to handle massive concurrency with minimal overhead.
5. **High-Performance Refinement:** Moving from heavy synchronization and standard maps to lock-free primitives, pre-allocated buffers, and finally a robust **Scalable Ring Buffer with Backpressure**.

### The Core Assumption: Strict Serializability
The fundamental constraint of this project is that **the commit order must match the production order.** In a real-world database or
streaming system, this ensures that if Transaction 1 happened before Transaction 2, their side effects are applied in that specific sequence,
maintaining data integrity while benefiting from the speed of parallel processing in the middle.

> Note: to keep the focus on architectural patterns, the work is simulated by `Thread.sleep()`.
> While this is a perfect proxy for **I/O-bound** workloads (e.g., waiting for a database or an API),
> it is not a good simulation of **CPU-bound** workloads (e.g., complex encryption or image processing).
> Still the algorithmic approaches and the sequencer logic remain valid regardless of the work type; feel free to replace
> `simulateWork()` with your own realistic implementation to see how it affects the benchmarks for your workload and your hardware.

## Stages


### Stage 1: Single-Threaded Simulation
The baseline. A single thread performs both production and consumption sequentially.
- **Pros:** Extremely simple, no concurrency overhead, guaranteed ordering.
- **Cons:** Slowest possible implementation; production stops during consumption.
- **Best For:** Simple CLI tools, batch scripts where performance is irrelevant, or debugging the core logic.

### Stage 2: Two-Threaded Simulation
Decoupling production and consumption using two threads and a `LinkedBlockingQueue`.
- **Pros:** Producer is no longer blocked by the consumer's immediate work.
- **Cons:** Throughput is still capped by a single consumer thread.
- **Best For:** Simple GUI apps (keep UI responsive while processing in background) or low-volume logging.

### Stage 3: Parallel Consumers
Scaling consumption by using multiple threads to process items from a shared queue.
- **Pros:** High throughput and low latency; utilizes multiple CPU cores.
- **Cons:** **Out-of-Order Commits.** Items finish based on their individual processing time, not their arrival order.
- **Best For:** Use cases where **order doesn't matter**—e.g., sending independent notification emails, resizing images in a folder, or independent web scraping tasks.

### Stage 4: Parallel Consumers with Sequencer
Processing items in parallel but using a **Reorder Buffer** (TreeMap) to restore order.
- **Pros:** Combines Stage 3's speed with ordering guarantees.
- **Cons:** Synchronization overhead on the `TreeMap` can become a bottleneck under high contention.
- **Best For:** General-purpose ordered processing (e.g., handling financial transactions or message streams with dependencies) where volume is moderate.

### Stage 5: The Virtual Thread Sprint
Leveraging **Java Virtual Threads** to handle consumption.
- **Pros:** Dramatically higher throughput for I/O-bound tasks; simpler code as you don't need to manage thread pools.
- **Cons:** Requires Java 21+; still uses the `TreeMap` sequencer which can be a point of contention.
- **Best For:** High-concurrency network servers or I/O-heavy pipelines where thousands of tasks need to run simultaneously.

### Stage 6: Lock-Free / Low-Contention Sequencer
Optimizing the Reorder Buffer using a pre-allocated `AtomicReferenceArray`.
- **Pros:** Ultra-low latency; removes heavy locking from the "insert" phase.
- **Cons:** Fixed-size buffer; will crash or lose data if input exceeds `ITEM_COUNT`.
- **Best For:** Ultra-high-performance systems with a **fixed, known volume** of data (e.g., specific batch jobs with pre-allocated memory).

### Stage 7: Scalable Ring Buffer with Backpressure
The "Gold Standard." Uses modulo mapping for the buffer and a `Semaphore` for backpressure.
- **Pros:** Sustainable high performance; handles infinite streams safely without memory exhaustion.
- **Cons:** Slightly more complex coordination logic than naive implementations.
- **Best For:** **Production-grade high-performance systems.** Ideal for streaming platforms, real-time data ingestion, or any system requiring high-throughput ordered processing of unbounded data.

---

### Summary Table

| Stage | Name | Throughput | Ordering | Scalability (Vertical) | Complexity | Recommendation           |
| :--- | :--- | :--- |:---------|:-----------------------| :--- |:-------------------------|
| **1** | Single-Threaded | Low | Yes      | N/A                    | Minimal | Debugging/Basics         |
| **2** | Two-Threaded | Low | Yes      | Single-thread          | Low | Responsive UIs           |
| **3** | Parallel Consumers | High | No       | Core-bound             | Low | Independent tasks        |
| **4** | Parallel + Sequencer | High | Yes      | Core-bound             | Medium | Standard ordered pipelines |
| **5** | Virtual Thread Sprint | Very High | Yes      | Massive (Millions)     | Low | I/O-heavy streams        |
| **6** | Lock-Free Sequencer | Ultra High | Yes      | Memory-bound           | High | Fixed-volume high-perf   |
| **7** | Scalable Ring Buffer | Ultra High | Yes      | Massive (Millions)     | Medium | Production Streaming     |

---

### Performance Benchmarks (10,000 Items)
*Tested on a machine with 10 cores (8 performance, 2 efficiency).*

| Stage | Implementation | Duration (ms) | Speedup | Max Buffer Size |
| :--- | :--- | :--- | :--- | :--- |
| **1** | Single-Threaded | 52,630 ms | 1x | 1 (Sequential) |
| **2** | Two-Threaded | 52,661 ms | 1x | 1 (Consumer cap) |
| **3** | Parallel Consumers | 4,415 ms | 12x | N/A (Ordered Fail) |
| **4** | Parallel + Sequencer | 4,403 ms | 12x | 25 |
| **5** | Virtual Threads | 123 ms | 427x | 3,143 |
| **6** | Lock-Free Sequencer | **58 ms** | **907x** | 2,285 |
| **7** | Scalable Ring Buffer| 120 ms | 438x | 770 (Cap: 1024) |

#### Key Insights:
1.  **Stage 5 (The Virtual Thread Jump):** Moving from platform threads (Stage 4) to Virtual Threads (Stage 5) provided a **35x improvement** in this I/O-simulated workload.
2.  **Stage 6 vs Stage 7:** Stage 6 is the absolute fastest because it uses a pre-allocated buffer for the entire input. Stage 7 is slightly slower but far more robust, as it achieves extreme speed while strictly limiting memory usage to a 1,024-item ring buffer via backpressure.
3.  **Mechanical Sympathy:** The jump from 4,403ms to 58ms shows that once the bottleneck of "waiting for work" is removed by Virtual Threads, the choice of data structures and synchronization primitives determines the final "Sprint" speed.

---

### 🏆 The Winner: Stage 7 (Scalable Ring Buffer)
While Stage 6 is slightly faster in benchmarks, **Stage 7 is the production winner**. 

**Why?** Because it is **Resource-Aware**. By combining the lock-free mapping of Stage 6 with a `Semaphore` for backpressure, it creates a system that:
-   Can process an **infinite stream** of data.
-   Has a **fixed memory footprint**.
-   Automatically **throttles the producer** if the system becomes overloaded.

This is the architectural pattern used by high-performance engines like the LMAX Disruptor, Akka Streams, and modern reactive libraries, but implemented here using pure, lightweight Java primitives and Virtual Threads.
