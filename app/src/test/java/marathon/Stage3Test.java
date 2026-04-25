package marathon;

import org.junit.jupiter.api.Test;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Stage3Test {

    private static final int ITEM_COUNT = 100;
    private static final long SEED = 42L;
    private static final int THREAD_COUNT = Runtime.getRuntime().availableProcessors();

    @Test
    void stage3_ParallelConsumers_FailsOrdering() throws InterruptedException {
        Random random = new Random(SEED);
        CommitTracker tracker = new CommitTracker();
        BlockingQueue<WorkItem> queue = new LinkedBlockingQueue<>();
        CountDownLatch latch = new CountDownLatch(ITEM_COUNT);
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

        // Consumers
        ExecutorService executor = Executors.newFixedThreadPool(THREAD_COUNT);
        AtomicBoolean failedOrdering = new AtomicBoolean(false);

        for (int i = 0; i < ITEM_COUNT; i++) {
            executor.submit(() -> {
                try {
                    WorkItem item = queue.take();
                    simulateWork(item);
                    tracker.commit(item.id());
                } catch (IllegalStateException e) {
//                    System.err.println("Commit Error: " + e.getMessage());
                    failedOrdering.set(true);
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
        System.out.println("Stage 3 - Parallel Duration: " + duration + "ms");

        assertTrue(failedOrdering.get(), "Stage 3 should have failed ordering!");
    }

    private void simulateWork(WorkItem item) throws InterruptedException {
        if (item.workSimulation() > 0) {
            Thread.sleep(item.workSimulation());
        }
    }
}
