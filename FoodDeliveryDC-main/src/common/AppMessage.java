package common;

import java.io.Serializable;
import java.util.Arrays;

/** An application-level message (order/delivery event) passed between processes. */
public final class AppMessage implements Serializable {

    private static final long serialVersionUID = 1L;

    public final int senderId;
    public final String senderName;
    public final String eventDescription;

    /** Private + copied on the way in and out: a public array would be externally mutable. */
    private final int[] vectorClock;

    public AppMessage(int senderId, String senderName, String eventDescription, int[] vectorClock) {
        this.senderId = senderId;
        this.senderName = senderName;
        this.eventDescription = eventDescription;
        this.vectorClock = Arrays.copyOf(vectorClock, vectorClock.length);
    }

    public int[] vectorClock() {
        return Arrays.copyOf(vectorClock, vectorClock.length);
    }

    @Override
    public String toString() {
        return "[" + senderName + "] \"" + eventDescription + "\" VC=" + VectorClock.format(vectorClock);
    }
}
