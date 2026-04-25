package marathon;

import org.junit.jupiter.api.Test;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class Stage6Test {

    private static final int ITEM_COUNT = 1000;
    private static final long SEED = 42L;

    @Test
    void stage6_LockFreeSequencer() throws InterruptedException {
        Random random = new Random(SEED);
        CommitTracker tracker = new CommitTracker();
        BlockingQueue<WorkItem> queue = new LinkedBlockingQueue<>();
        CountDownLatch latch = new CountDownLatch(ITEM_COUNT);
        
        // Pre-allocated array for lock-free "put"
        AtomicReferenceArray<WorkItem> reorderBuffer = new AtomicReferenceArray<>(ITEM_COUNT);
        AtomicLong nextExpectedId = new AtomicLong(0);
        AtomicInteger currentBufferSize = new AtomicInteger(0);
        AtomicInteger maxBufferSize = new AtomicInteger(0);
        
        long startTime = System.currentTimeMillis();

        // Producer
        Thread producer = Thread.ofVirtual().start(() -> {
            for (int i = 0; i < ITEM_COUNT; i++) {
                try {
                    queue.put(new WorkItem(i, random.nextInt(10)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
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
                        
                        // Lock-free insert into the pre-allocated slot
                        reorderBuffer.set((int) item.id(), item);
                        maxBufferSize.accumulateAndGet(currentBufferSize.incrementAndGet(), Math::max);
                        
                        // Coordination: Only one thread needs to "drain" the buffer at a time.
                        // For simplicity in this stage, we'll use a synchronized "drainer" 
                        // but the *insert* remains lock-free.
                        synchronized (nextExpectedId) {
                            while (true) {
                                long currentId = nextExpectedId.get();
                                if (currentId < ITEM_COUNT) {
                                    WorkItem toCommit = reorderBuffer.get((int) currentId);
                                    if (toCommit != null) {
                                        tracker.commit(toCommit.id());
                                        reorderBuffer.set((int) currentId, null);
                                        currentBufferSize.decrementAndGet();
                                        nextExpectedId.incrementAndGet();
                                        continue;
                                    }
                                }
                                break;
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
        System.out.println("Stage 6 - Lock-Free Sequencer Duration: " + duration + "ms");
        System.out.println("Max buffer size was: " + maxBufferSize.get());
        assertEquals(ITEM_COUNT - 1, tracker.getLastCommittedId());
    }

    private void simulateWork(WorkItem item) throws InterruptedException {
        if (item.workSimulation() > 0) {
            Thread.sleep(item.workSimulation());
        }
    }
}
