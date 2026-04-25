package marathon;

import org.junit.jupiter.api.Test;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Stage2Test {

    private static final int ITEM_COUNT = 10;
    private static final long SEED = 42L;

    @Test
    void stage2_MultiThreadedBlockingQueue() throws InterruptedException {
        Random random = new Random(SEED);
        CommitTracker tracker = new CommitTracker();
        BlockingQueue<WorkItem> queue = new LinkedBlockingQueue<>();
        long startTime = System.currentTimeMillis();

        Thread producer = new Thread(() -> {
            for (int i = 0; i < ITEM_COUNT; i++) {
                try {
                    queue.put(new WorkItem(i, random.nextInt(10)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        Thread consumer = new Thread(() -> {
            for (int i = 0; i < ITEM_COUNT; i++) {
                try {
                    WorkItem item = queue.take();
                    simulateWork(item);
                    tracker.commit(item.id());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        producer.start();
        consumer.start();

        producer.join();
        consumer.join();

        long duration = System.currentTimeMillis() - startTime;
        System.out.println("Stage 2 - Multi-Threaded Duration: " + duration + "ms");

        assertEquals(ITEM_COUNT - 1, tracker.getLastCommittedId());
    }

    private void simulateWork(WorkItem item) throws InterruptedException {
        if (item.workSimulation() > 0) {
            Thread.sleep(item.workSimulation());
        }
    }
}
