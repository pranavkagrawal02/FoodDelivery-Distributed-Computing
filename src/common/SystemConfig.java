package common;

/** Shared configuration so every process agrees on ids, names and ports. */
public final class SystemConfig {

    private SystemConfig() { }

    public static final int NUM_PROCESSES = 4;
    public static final String GROUP_LABEL = "GROUP 33";

    public static final int CUSTOMER = 0;
    public static final int RESTAURANT = 1;
    public static final int DELIVERY_PARTNER = 2;
    public static final int ORDER_PROCESSOR = 3;

    /** Kept private: a public array would be globally mutable. Use {@link #name(int)}. */
    private static final String[] NAMES = {
        "Customer", "Restaurant", "DeliveryPartner", "OrderProcessor"
    };

    /** Host every process binds to and looks peers up on. Override with -Dfd.host=... */
    public static final String HOST = System.getProperty("fd.host", "localhost");

    /**
     * Simulated one-way channel latency in milliseconds, applied on the receiving side.
     * Default 0. Raise it (-Dfd.channelDelayMs=1200) to make in-transit messages
     * observable during a snapshot demo.
     */
    public static final long CHANNEL_DELAY_MS = Long.getLong("fd.channelDelayMs", 0L);

    /**
     * Latency for one specific incoming channel, overriding {@link #CHANNEL_DELAY_MS}.
     * Set with -Dfd.channelDelayFrom.&lt;senderId&gt;=millis. Delaying a single channel is
     * what lets a snapshot catch a message in flight: the marker still arrives promptly on
     * every other channel, so the receiver records its state before the slow message lands.
     */
    public static long channelDelayMs(int fromId) {
        Long override = Long.getLong("fd.channelDelayFrom." + fromId);
        return override != null ? override : CHANNEL_DELAY_MS;
    }

    /** Process i listens on basePort + i. Default 1100 -> ports 1100..1103. */
    private static volatile int basePort = Integer.getInteger("fd.basePort", 1100);

    public static String name(int processId) {
        return NAMES[processId];
    }

    public static int port(int processId) {
        return basePort + processId;
    }

    /** Must be called before any process binds. Used by the test suite to isolate clusters. */
    public static void setBasePort(int newBasePort) {
        basePort = newBasePort;
    }

    /**
     * RMI stubs carry the address the server believes it has. On a multi-machine run that
     * must be the LAN address, or peers receive stubs pointing back at 127.0.0.1.
     */
    public static void applyRmiHostname() {
        if (!"localhost".equals(HOST) && !"127.0.0.1".equals(HOST)
                && System.getProperty("java.rmi.server.hostname") == null) {
            System.setProperty("java.rmi.server.hostname", HOST);
        }
    }
}
