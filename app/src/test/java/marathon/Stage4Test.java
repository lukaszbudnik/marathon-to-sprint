package marathon;

import org.junit.jupiter.api.Test;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class Stage4Test {

    private static final int ITEM_COUNT = 100;
    private static final long SEED = 42L;
    private static final int THREAD_COUNT = Runtime.getRuntime().availableProcessors();

    @Test
    void stage4_ParallelWithSequencer() throws InterruptedException {
        Random random = new Random(SEED);
        CommitTracker tracker = new CommitTracker();
        BlockingQueue<WorkItem> queue = new LinkedBlockingQueue<>();
        CountDownLatch latch = new CountDownLatch(ITEM_COUNT);
        
        // The Reorder Buffer
        TreeMap<Long, WorkItem> reorderBuffer = new TreeMap<>();
        AtomicLong nextExpectedId = new AtomicLong(0);
        AtomicInteger maxBufferSize = new AtomicInteger();
        
        long startTime = System.currentTimeMillis();

        // Producer
        Thread producer = new Thread(() -> {
            for (int i = 0; i < ITEM_COUNT; i++) {
                try {
                    queue.put(new WorkItem(i, random.nextInt(10)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        // Parallel Consumers
        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        for (int i = 0; i < ITEM_COUNT; i++) {
            executor.submit(() -> {
                try {
                    WorkItem item = queue.take();
                    simulateWork(item);
                    
                    // Sequencer Phase
                    synchronized (reorderBuffer) {
                        reorderBuffer.put(item.id(), item);

                        maxBufferSize.set(Math.max(maxBufferSize.get(), reorderBuffer.size()));
                        
                        // Drain the buffer as much as possible in order
                        while (reorderBuffer.containsKey(nextExpectedId.get())) {
                            WorkItem toCommit = reorderBuffer.remove(nextExpectedId.get());
                            tracker.commit(toCommit.id());
                            nextExpectedId.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown();
                }
            });
        }

        producer.start();
        latch.await();
        executor.shutdown();
        producer.join();

        long duration = System.currentTimeMillis() - startTime;
        System.out.println("Stage 4 - Parallel with Sequencer Duration: " + duration + "ms");
        System.out.println("Max buffer size was: " + maxBufferSize);

        assertEquals(ITEM_COUNT - 1, tracker.getLastCommittedId());
    }

    private void simulateWork(WorkItem item) throws InterruptedException {
        if (item.workSimulation() > 0) {
            Thread.sleep(item.workSimulation());
        }
    }
}
