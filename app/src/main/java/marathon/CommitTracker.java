package marathon;

import java.util.concurrent.atomic.AtomicLong;

public class CommitTracker {
    private final AtomicLong lastCommittedId = new AtomicLong(-1);

    public void commit(long id) {
        long expected = lastCommittedId.get() + 1;
        if (id != expected) {
            throw new IllegalStateException("Out of order commit! Expected " + expected + " but got " + id);
        }
        lastCommittedId.set(id);
    }

    public long getLastCommittedId() {
        return lastCommittedId.get();
    }
}
