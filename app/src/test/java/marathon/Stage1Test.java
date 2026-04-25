package marathon;

import org.junit.jupiter.api.Test;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Stage1Test {

    private static final int ITEM_COUNT = 10;
    private static final long SEED = 42L;

    @Test
    void stage1_SingleThreadedSimulation() throws InterruptedException {
        Random random = new Random(SEED);
        CommitTracker tracker = new CommitTracker();
        long startTime = System.currentTimeMillis();

        for (int i = 0; i < ITEM_COUNT; i++) {
            // Producer
            WorkItem item = new WorkItem(i, random.nextInt(10));
            
            // Consumer (Sequential)
            simulateWork(item);
            tracker.commit(item.id());
        }

        long duration = System.currentTimeMillis() - startTime;
        System.out.println("Stage 1 - Single Threaded Duration: " + duration + "ms");

        assertEquals(ITEM_COUNT - 1, tracker.getLastCommittedId());
    }

    private void simulateWork(WorkItem item) throws InterruptedException {
        if (item.workSimulation() > 0) {
            Thread.sleep(item.workSimulation());
        }
    }
}
