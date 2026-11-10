package test;

import common.AbstractProcess;
import common.Colors;
import common.SystemConfig;
import common.VectorClock;
import processes.CustomerProcess;
import processes.DeliveryPartnerProcess;
import processes.OrderProcessorProcess;
import processes.RestaurantProcess;

import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

/**
 * End-to-end test suite for the vector clocks and the Chandy-Lamport snapshot.
 *
 * <p>Each integration test spins up a real four-process cluster on its own port range,
 * talking over real RMI, then shuts it down. Run with:</p>
 * <pre>java -cp out test.TestRunner</pre>
 */
public final class TestRunner {

    private static final int C = SystemConfig.CUSTOMER;
    private static final int R = SystemConfig.RESTAURANT;
    private static final int D = SystemConfig.DELIVERY_PARTNER;
    private static final int OP = SystemConfig.ORDER_PROCESSOR;

    private static int nextBasePort = 21100;

    public static void main(String[] args) throws Exception {
        long started = System.currentTimeMillis();

        run("1. VECTOR CLOCK RULES (unit)", TestRunner::vectorClockRules);
        run("2. CAUSALITY ACROSS PROCESSES", TestRunner::causalityAcrossProcesses);
        run("3. CONCURRENT EVENT DETECTION", TestRunner::concurrentEventDetection);
        run("4. FULL ORDER FLOW + SNAPSHOT + CONSISTENT CUT", TestRunner::fullFlowAndSnapshot);
        run("5. IN-TRANSIT MESSAGE CAPTURED BY SNAPSHOT", TestRunner::inTransitCapture);
        run("6. CONCURRENT LOAD (deadlock regression)", TestRunner::concurrentLoad);
        run("7. SHUTDOWN RELEASES THE RMI PORT", TestRunner::shutdownReleasesPort);

        long millis = System.currentTimeMillis() - started;
        System.out.println();
        System.out.println("=".repeat(75));
        if (Assert.failures().isEmpty()) {
            System.out.println("ALL TESTS PASSED  -  " + Assert.checks() + " checks in " + millis + " ms");
            System.out.println("=".repeat(75));
            System.exit(0);
        } else {
            System.out.println(Assert.failures().size() + " FAILURE(S) of " + Assert.checks() + " checks:");
            for (String failure : Assert.failures()) {
                System.out.println("  - " + failure);
            }
            System.out.println("=".repeat(75));
            System.exit(1);
        }
    }

    // ===================================================================
    // 1. Vector clock rules
    // ===================================================================

    private static void vectorClockRules() {
        VectorClock clock = new VectorClock(4);
        clock.tick(0);
        Assert.arrayEq("tick increments only the owner slot", new int[] {1, 0, 0, 0}, clock.snapshotArray());

        clock.receiveMerge(0, new int[] {0, 3, 2, 0});
        Assert.arrayEq("receiveMerge takes component-wise max then increments own slot",
                new int[] {2, 3, 2, 0}, clock.snapshotArray());

        int[] leaked = clock.snapshotArray();
        leaked[1] = 999;
        Assert.arrayEq("snapshotArray hands back a copy, not the live clock",
                new int[] {2, 3, 2, 0}, clock.snapshotArray());

        int[] earlier = {1, 0, 0, 0};
        int[] later = {1, 1, 0, 0};
        int[] sibling = {0, 1, 0, 0};

        Assert.isTrue("happenedBefore [1,0,0,0] -> [1,1,0,0]", VectorClock.happenedBefore(earlier, later));
        Assert.isFalse("happenedBefore is not symmetric", VectorClock.happenedBefore(later, earlier));
        Assert.isFalse("an event does not happen before itself", VectorClock.happenedBefore(earlier, earlier));

        Assert.isTrue("[1,0,0,0] || [0,1,0,0] are concurrent", VectorClock.areConcurrent(earlier, sibling));
        Assert.isFalse("ordered events are not concurrent", VectorClock.areConcurrent(earlier, later));
        Assert.isFalse("identical events are not concurrent", VectorClock.areConcurrent(earlier, earlier.clone()));

        Assert.eq("relation ->", "->", VectorClock.relation(earlier, later));
        Assert.eq("relation <-", "<-", VectorClock.relation(later, earlier));
        Assert.eq("relation ==", "==", VectorClock.relation(earlier, earlier.clone()));
        Assert.eq("relation ||", "||", VectorClock.relation(earlier, sibling));

        Assert.throwsIllegalArgument("receiveMerge rejects a mismatched clock length",
                () -> new VectorClock(4).receiveMerge(0, new int[] {1, 2}));
        Assert.throwsIllegalArgument("happenedBefore rejects a mismatched clock length",
                () -> VectorClock.happenedBefore(new int[] {1, 2, 3, 4}, new int[] {1, 2}));
    }

    // ===================================================================
    // 2. Causality across real processes
    // ===================================================================

    private static void causalityAcrossProcesses() throws Exception {
        try (Cluster cluster = new Cluster()) {
            cluster.customer.internalEvent("Customer browsing the menu");
            cluster.customer.internalEvent("Customer selected Pizza");
            cluster.customer.internalEvent("Customer confirmed delivery address");
            cluster.customer.sendEvent(OP, "New order placed: Pizza");

            int[] sendStamp = cluster.customer.currentVC();
            Assert.arrayEq("three internal events then a send leave the Customer at [4,0,0,0]",
                    new int[] {4, 0, 0, 0}, sendStamp);

            Assert.isTrue("Order Processor receives the order",
                    await(5000, () -> cluster.orderProcessor.currentVC()[C] == 4));

            int[] receiveStamp = cluster.orderProcessor.currentVC();
            Assert.arrayEq("receive merges the sender's clock and ticks its own slot",
                    new int[] {4, 0, 0, 1}, receiveStamp);
            Assert.isTrue("the send causally precedes the receive",
                    VectorClock.happenedBefore(sendStamp, receiveStamp));
        }
    }

    // ===================================================================
    // 3. Concurrency detection
    // ===================================================================

    private static void concurrentEventDetection() throws Exception {
        try (Cluster cluster = new Cluster()) {
            cluster.customer.internalEvent("Customer browsing the menu");
            cluster.restaurant.internalEvent("Restaurant received order and checked material");

            int[] customerStamp = cluster.customer.currentVC();
            int[] restaurantStamp = cluster.restaurant.currentVC();

            Assert.arrayEq("Customer local event", new int[] {1, 0, 0, 0}, customerStamp);
            Assert.arrayEq("Restaurant local event", new int[] {0, 1, 0, 0}, restaurantStamp);
            Assert.isTrue("two uncommunicated local events are concurrent",
                    VectorClock.areConcurrent(customerStamp, restaurantStamp));
            Assert.eq("relation reports them as concurrent",
                    "||", VectorClock.relation(customerStamp, restaurantStamp));
        }
    }

    // ===================================================================
    // 4. Full demo flow, snapshot, consistent cut, repeat snapshot
    // ===================================================================

    private static void fullFlowAndSnapshot() throws Exception {
        try (Cluster cluster = new Cluster()) {
            CustomerProcess customer = cluster.customer;
            RestaurantProcess restaurant = cluster.restaurant;
            DeliveryPartnerProcess delivery = cluster.delivery;
            OrderProcessorProcess orderProcessor = cluster.orderProcessor;

            // Customer menu 1, 2, 3, 4
            customer.internalEvent("Customer browsing the menu");
            customer.internalEvent("Customer selected Pizza");
            customer.internalEvent("Customer confirmed delivery address");
            customer.sendEvent(OP, "New order placed: Pizza");
            Assert.isTrue("Order Processor received the new order",
                    await(5000, () -> orderProcessor.currentVC()[C] == 4));

            // Order Processor menu 1, 2, 3
            orderProcessor.internalEvent("Order Processor validating order");
            orderProcessor.internalEvent("Order Processor processing payment");
            orderProcessor.sendEvent(C, "Payment Successful");
            orderProcessor.internalEvent("Order Processor marking payment successful");
            orderProcessor.sendEvent(R, "Forwarded order after successful payment");
            Assert.isTrue("Restaurant received the forwarded order",
                    await(5000, () -> restaurant.currentVC()[OP] == 6));

            // Delivery Partner menu 1
            delivery.sendEvent(OP, "Delivery Partner is active and available");
            Assert.isTrue("Order Processor saw the partner come online",
                    await(5000, () -> orderProcessor.currentVC()[D] == 1));

            // Restaurant menu 1, 3, 4, 5, 6, 7, 8
            restaurant.internalEvent("Restaurant received order and checked material");
            restaurant.internalEvent("Restaurant confirmed materials available");
            restaurant.internalEvent("Restaurant started preparation");
            restaurant.internalEvent("Restaurant prepared ingredients");
            restaurant.internalEvent("Restaurant cooked order");
            restaurant.internalEvent("Restaurant packed order");
            restaurant.sendEvent(OP, "Order Ready");

            // Order Processor reacts automatically and dispatches the delivery request
            Assert.isTrue("Delivery Partner received the automatic Delivery Request",
                    await(5000, () -> delivery.currentVC()[D] == 2));

            // Delivery Partner menu 2, 3, 4
            delivery.sendEvent(OP, "Order Picked Up");
            delivery.sendEvent(C, "Order On The Way");
            delivery.sendEvent(C, "Order Delivered");
            delivery.sendEvent(OP, "Delivery Completed");

            boolean settled = await(10000, () ->
                    customer.currentVC()[C] == 8
                            && restaurant.currentVC()[R] == 8
                            && delivery.currentVC()[D] == 6
                            && orderProcessor.currentVC()[OP] == 14
                            && cluster.quiescent());
            Assert.isTrue("the whole flow settles with no messages left in flight", settled);

            Assert.eq("Customer logged 8 local events", 8, customer.currentVC()[C]);
            Assert.eq("Restaurant logged 8 local events", 8, restaurant.currentVC()[R]);
            Assert.eq("Delivery Partner logged 6 local events", 6, delivery.currentVC()[D]);
            Assert.eq("Order Processor logged 14 local events", 14, orderProcessor.currentVC()[OP]);

            Assert.isTrue("the Customer's final state causally follows its own order placement",
                    VectorClock.happenedBefore(new int[] {4, 0, 0, 0}, customer.currentVC()));

            // ---- snapshot 1, initiated by the Customer (menu option 33) ----
            customer.initiateSnapshot();
            Assert.isTrue("all four processes complete the first snapshot",
                    await(10000, () -> cluster.allSnapshotsComplete()));

            for (AbstractProcess process : cluster.all) {
                String report = process.getSnapshotReport();
                Assert.contains("report for " + name(process) + " records a state", report, "Recorded VC");
                Assert.eq("report for " + name(process) + " covers all three incoming channels",
                        3, countOccurrences(report, "Channel "));
            }

            int[][] cut = cluster.recordedCut();
            Assert.isTrue("the recorded cut is consistent", isConsistentCut(cut));

            // The initiator collects every local snapshot and assembles the global state.
            Assert.isTrue("the initiator assembles the global snapshot with no manual step",
                    await(10000, () -> customer.getGlobalSnapshotReport() != null));
            String global = customer.getGlobalSnapshotReport();
            for (int i = 0; i < SystemConfig.NUM_PROCESSES; i++) {
                Assert.contains("the global snapshot includes " + SystemConfig.name(i),
                        global, "Process " + SystemConfig.name(i) + " | Recorded VC");
            }
            Assert.contains("the global snapshot states its consistency verdict",
                    global, "Cut is CONSISTENT");
            Assert.isTrue("a non-initiator holds no global snapshot of its own",
                    restaurant.getGlobalSnapshotReport() == null);

            // ---- snapshot 2, initiated by the Order Processor ----
            customer.internalEvent("Customer browsing the menu");
            restaurant.internalEvent("Restaurant cooked order");
            delivery.sendEvent(OP, "Order Picked Up");
            Assert.isTrue("the extra events settle before the second snapshot",
                    await(10000, () -> customer.currentVC()[C] == 9
                            && restaurant.currentVC()[R] == 9
                            && delivery.currentVC()[D] == 7
                            && orderProcessor.currentVC()[OP] == 15
                            && cluster.quiescent()));

            orderProcessor.initiateSnapshot();
            Assert.isTrue("a second snapshot runs to completion on all four processes",
                    await(10000, () -> customer.recordedVectorClock() != null
                            && customer.recordedVectorClock()[C] == 9
                            && restaurant.recordedVectorClock()[R] == 9
                            && delivery.recordedVectorClock()[D] == 7
                            && orderProcessor.recordedVectorClock()[OP] == 15));

            Assert.isTrue("the second recorded cut is consistent too", isConsistentCut(cluster.recordedCut()));

            Assert.isTrue("the second initiator assembles its own global snapshot",
                    await(10000, () -> orderProcessor.getGlobalSnapshotReport() != null));
            Assert.isTrue("the earlier initiator no longer claims to hold the global snapshot",
                    customer.getGlobalSnapshotReport() == null);
            Assert.contains("the second global snapshot reflects the newer states",
                    orderProcessor.getGlobalSnapshotReport(), "Recorded VC = [9,");

            // exercises health(), getSnapshotReport() and the cut analysis over RMI
            customer.printConsolidatedReport();
        }
    }

    // ===================================================================
    // 5. In-transit capture
    // ===================================================================

    private static void inTransitCapture() throws Exception {
        try (Cluster cluster = new Cluster()) {
            // Hold traffic on the DeliveryPartner -> Customer channel long enough that the
            // Customer records its state, and the marker on that channel, after the message.
            cluster.customer.setChannelDelay(D, 1200);

            cluster.delivery.sendEvent(C, "Order On The Way");
            Thread.sleep(200);
            cluster.orderProcessor.initiateSnapshot();

            Assert.isTrue("every process completes the snapshot",
                    await(15000, () -> cluster.allSnapshotsComplete()));

            String report = cluster.customer.getSnapshotReport();
            Assert.contains("the Customer records one in-transit message", report, "1 message(s) in transit");
            Assert.contains("the in-transit message is the delayed one", report, "Order On The Way");
            Assert.contains("it is recorded on the DeliveryPartner channel", report,
                    "Channel DeliveryPartner -> Customer");
            Assert.isTrue("the cut is still consistent with a message in flight",
                    isConsistentCut(cluster.recordedCut()));

            Assert.isTrue("the delayed message is eventually delivered",
                    await(5000, () -> cluster.customer.currentVC()[D] >= 1));

            Assert.isTrue("the initiator assembles the global snapshot",
                    await(15000, () -> cluster.orderProcessor.getGlobalSnapshotReport() != null));
            Assert.contains("the assembled global snapshot carries the in-transit message",
                    cluster.orderProcessor.getGlobalSnapshotReport(),
                    "1 message(s) in transit -> [Order On The Way]");
            Assert.contains("and still reports a consistent cut",
                    cluster.orderProcessor.getGlobalSnapshotReport(), "Cut is CONSISTENT");
        }
    }

    // ===================================================================
    // 6. Concurrent load: the old code deadlocked here
    // ===================================================================

    private static void concurrentLoad() throws Exception {
        final int perPeer = 30;
        final int expectedOwnSlot = 6 * perPeer; // 3*N sends + 3*N receives

        Colors.setQuiet(true);
        try (Cluster cluster = new Cluster()) {
            List<Thread> senders = new ArrayList<>();
            for (final AbstractProcess process : cluster.all) {
                Thread sender = new Thread(() -> {
                    for (int k = 0; k < perPeer; k++) {
                        for (int target = 0; target < SystemConfig.NUM_PROCESSES; target++) {
                            if (target == indexOf(cluster, process)) continue;
                            process.sendEvent(target, "load probe " + k);
                        }
                    }
                });
                senders.add(sender);
            }
            for (Thread sender : senders) sender.start();
            for (Thread sender : senders) sender.join(30000);

            boolean settled = await(30000, () -> {
                for (int i = 0; i < SystemConfig.NUM_PROCESSES; i++) {
                    if (cluster.all[i].currentVC()[i] != expectedOwnSlot) return false;
                }
                return cluster.quiescent();
            });

            Colors.setQuiet(false);
            Assert.isTrue("360 concurrent cross-messages complete without deadlock", settled);
            for (int i = 0; i < SystemConfig.NUM_PROCESSES; i++) {
                Assert.eq(SystemConfig.name(i) + " counted every send and receive",
                        expectedOwnSlot, cluster.all[i].currentVC()[i]);
            }
        } finally {
            Colors.setQuiet(false);
        }
    }

    // ===================================================================
    // 7. Shutdown actually releases the port
    // ===================================================================

    private static void shutdownReleasesPort() throws Exception {
        try (Cluster cluster = new Cluster()) {
            int port = SystemConfig.port(C);
            Registry before = LocateRegistry.getRegistry(SystemConfig.HOST, port);
            Assert.isTrue("the Customer is reachable while running",
                    before.lookup(SystemConfig.name(C)) != null);

            cluster.customer.shutdown();

            boolean unbound = false;
            try {
                LocateRegistry.getRegistry(SystemConfig.HOST, port).lookup(SystemConfig.name(C));
            } catch (RemoteException expected) {
                unbound = true;
            }
            Assert.isTrue("after shutdown the registry is gone and the port is released", unbound);
        }
    }

    // ===================================================================
    // Harness
    // ===================================================================

    /** A real four-process cluster on its own port range. */
    private static final class Cluster implements AutoCloseable {
        final CustomerProcess customer;
        final RestaurantProcess restaurant;
        final DeliveryPartnerProcess delivery;
        final OrderProcessorProcess orderProcessor;
        final AbstractProcess[] all;

        Cluster() throws Exception {
            SystemConfig.setBasePort(nextBasePort);
            nextBasePort += 10;
            customer = new CustomerProcess();
            restaurant = new RestaurantProcess();
            delivery = new DeliveryPartnerProcess();
            orderProcessor = new OrderProcessorProcess();
            all = new AbstractProcess[] {customer, restaurant, delivery, orderProcessor};
            for (AbstractProcess process : all) {
                process.startRegistryAndBind();
            }
        }

        boolean quiescent() {
            for (AbstractProcess process : all) {
                if (process.pendingDeliveries() > 0) return false;
            }
            return true;
        }

        boolean allSnapshotsComplete() {
            for (AbstractProcess process : all) {
                if (process.recordedVectorClock() == null) return false;
                if (process.getSnapshotReport().startsWith("(no snapshot")) return false;
            }
            return true;
        }

        int[][] recordedCut() {
            int[][] cut = new int[SystemConfig.NUM_PROCESSES][];
            for (int i = 0; i < SystemConfig.NUM_PROCESSES; i++) {
                cut[i] = all[i].recordedVectorClock();
            }
            return cut;
        }

        @Override
        public void close() {
            for (AbstractProcess process : all) {
                process.shutdown();
            }
        }
    }

    /**
     * A cut is consistent when no process recorded more knowledge about another process
     * than that process recorded about itself. Otherwise the snapshot would contain a
     * receive whose matching send falls outside the cut.
     */
    private static boolean isConsistentCut(int[][] cut) {
        for (int i = 0; i < cut.length; i++) {
            for (int j = 0; j < cut.length; j++) {
                if (cut[i] == null || cut[j] == null) return false;
                if (cut[i][j] > cut[j][j]) return false;
            }
        }
        return true;
    }

    private static int indexOf(Cluster cluster, AbstractProcess process) {
        for (int i = 0; i < cluster.all.length; i++) {
            if (cluster.all[i] == process) return i;
        }
        return -1;
    }

    private static String name(AbstractProcess process) {
        return process.getClass().getSimpleName();
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int at = haystack.indexOf(needle);
        while (at >= 0) {
            count++;
            at = haystack.indexOf(needle, at + needle.length());
        }
        return count;
    }

    private static boolean await(long timeoutMs, BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return true;
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return condition.getAsBoolean();
    }

    @FunctionalInterface
    private interface TestBody {
        void run() throws Exception;
    }

    private static void run(String title, TestBody body) {
        System.out.println();
        System.out.println("=".repeat(75));
        System.out.println("TEST " + title);
        System.out.println("=".repeat(75));
        Assert.section(title);
        try {
            body.run();
        } catch (Exception | AssertionError e) {
            Assert.isTrue(title + " threw " + e, false);
            e.printStackTrace(System.out);
        }
    }
}
