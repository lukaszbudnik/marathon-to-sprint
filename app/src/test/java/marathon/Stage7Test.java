package marathon;

import org.junit.jupiter.api.Test;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class Stage7Test {

    private static final int ITEM_COUNT = 1000;
    private static final int BUFFER_SIZE = 1024;
    private static final long SEED = 42L;


    @Test
    void stage7_ScalableRingBuffer() throws InterruptedException {
        Random random = new Random(SEED);
        CommitTracker tracker = new CommitTracker();
        BlockingQueue<WorkItem> queue = new LinkedBlockingQueue<>();
        CountDownLatch latch = new CountDownLatch(ITEM_COUNT);
        
        // Fixed-size Ring Buffer
        AtomicReferenceArray<WorkItem> reorderBuffer = new AtomicReferenceArray<>(BUFFER_SIZE);
        AtomicLong nextExpectedId = new AtomicLong(0);
        AtomicInteger currentBufferSize = new AtomicInteger(0);
        AtomicInteger maxBufferSize = new AtomicInteger(0);
        
        // BACKPRESSURE: Only allow BUFFER_SIZE items into the system at a time
        Semaphore inFlightLimit = new Semaphore(BUFFER_SIZE);
        
        long startTime = System.currentTimeMillis();

        // Producer
        Thread producer = Thread.ofVirtual().start(() -> {
            for (int i = 0; i < ITEM_COUNT; i++) {
                try {
                    inFlightLimit.acquire(); // Wait if the buffer is full
                    queue.put(new WorkItem(i, random.nextInt(5)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });

        // Virtual Thread per task
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < ITEM_COUNT; i++) {
                executor.submit(() -> {
                    try {
                        WorkItem item = queue.take();
                        simulateWork(item);
                        
                        // Map to Ring Buffer slot
                        int index = (int) (item.id() % BUFFER_SIZE);
                        reorderBuffer.set(index, item);
                        maxBufferSize.accumulateAndGet(currentBufferSize.incrementAndGet(), Math::max);
                        
                        // Coordination: Drain using a simple synchronized block (similar to Stage 6)
                        synchronized (nextExpectedId) {
                            while (true) {
                                long currentId = nextExpectedId.get();
                                int idx = (int) (currentId % BUFFER_SIZE);
                                WorkItem toCommit = reorderBuffer.get(idx);
                                
                                if (toCommit != null && toCommit.id() == currentId) {
                                    tracker.commit(toCommit.id());
                                    reorderBuffer.set(idx, null); // Free slot
                                    currentBufferSize.decrementAndGet();
                                    nextExpectedId.incrementAndGet();
                                    inFlightLimit.release(); // Allow next item into system
                                } else {
                                    break;
                                }
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        latch.countDown();
                    }
                });
            }
            
            producer.join();
            latch.await();
        }

        long duration = System.currentTimeMillis() - startTime;
        System.out.println("Stage 7 - Simplified Ring Buffer Duration: " + duration + "ms");
        System.out.println("Max buffer size was: " + maxBufferSize.get());
        assertEquals(ITEM_COUNT - 1, tracker.getLastCommittedId());
    }

    private void simulateWork(WorkItem item) throws InterruptedException {
        if (item.workSimulation() > 0) {
            Thread.sleep(item.workSimulation());
        }
    }
}
