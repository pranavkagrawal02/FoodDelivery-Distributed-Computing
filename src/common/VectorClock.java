package common;

import java.util.Arrays;

/**
 * Vector clock for N processes. Index i holds this process's knowledge of process i's
 * local event count.
 *
 * <p>The backing array is private: exposing it would let any caller mutate the clock
 * outside the lock that {@link #tick} and {@link #receiveMerge} rely on.</p>
 */
public final class VectorClock {

    private final int[] clock;

    public VectorClock(int n) {
        this.clock = new int[n];
    }

    public VectorClock(int[] initial) {
        this.clock = Arrays.copyOf(initial, initial.length);
    }

    public int size() {
        return clock.length;
    }

    /** Increment own slot. Used for internal events and before sending a message. */
    public synchronized void tick(int selfId) {
        clock[selfId]++;
    }

    /**
     * Merge with an incoming vector clock on message receipt.
     * Rule: take component-wise max, then increment own slot.
     */
    public synchronized void receiveMerge(int selfId, int[] incoming) {
        requireSameLength(clock, incoming);
        for (int i = 0; i < clock.length; i++) {
            clock[i] = Math.max(clock[i], incoming[i]);
        }
        clock[selfId]++;
    }

    /** Defensive copy: callers can never reach into the live clock. */
    public synchronized int[] snapshotArray() {
        return Arrays.copyOf(clock, clock.length);
    }

    /** Returns true if 'a' happened-before 'b' (a &lt;= b component-wise, and a != b). */
    public static boolean happenedBefore(int[] a, int[] b) {
        requireSameLength(a, b);
        boolean lessOrEqualEverywhere = true;
        boolean strictlyLessSomewhere = false;
        for (int i = 0; i < a.length; i++) {
            if (a[i] > b[i]) lessOrEqualEverywhere = false;
            if (a[i] < b[i]) strictlyLessSomewhere = true;
        }
        return lessOrEqualEverywhere && strictlyLessSomewhere;
    }

    /** Two events are concurrent if neither happened-before the other and they differ. */
    public static boolean areConcurrent(int[] a, int[] b) {
        requireSameLength(a, b);
        return !happenedBefore(a, b) && !happenedBefore(b, a) && !Arrays.equals(a, b);
    }

    /**
     * Human-readable causal relation between two timestamps:
     * {@code ->} a before b, {@code <-} b before a, {@code ==} identical, {@code ||} concurrent.
     */
    public static String relation(int[] a, int[] b) {
        if (Arrays.equals(a, b)) return "==";
        if (happenedBefore(a, b)) return "->";
        if (happenedBefore(b, a)) return "<-";
        return "||";
    }

    public static String format(int[] vc) {
        return Arrays.toString(vc);
    }

    private static void requireSameLength(int[] a, int[] b) {
        if (a == null || b == null) {
            throw new IllegalArgumentException("vector clock must not be null");
        }
        if (a.length != b.length) {
            throw new IllegalArgumentException(
                "vector clock length mismatch: " + a.length + " vs " + b.length);
        }
    }
}
