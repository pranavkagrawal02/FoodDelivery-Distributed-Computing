package common;

import java.rmi.NoSuchObjectException;
import java.rmi.NotBoundException;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.ExportException;
import java.rmi.server.UnicastRemoteObject;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Shared logic for every distributed process:
 * <ul>
 *   <li>owns a vector clock and logs every internal / send / receive event against it</li>
 *   <li>exposes itself over RMI so peers can call receiveMessage() / receiveMarker()</li>
 *   <li>implements the Chandy-Lamport global snapshot algorithm</li>
 * </ul>
 *
 * <h2>Why incoming traffic is queued per channel</h2>
 * Each peer gets its own inbound queue drained by its own worker thread. The RMI call only
 * enqueues, so:
 * <ul>
 *   <li>a sender is never blocked while the receiver reacts. That is what removes the
 *       deadlock: a synchronous RMI call made from inside a locked receive handler can
 *       block against a peer doing exactly the same thing in the opposite direction;</li>
 *   <li>messages and markers on one channel are delivered strictly in order, which is the
 *       FIFO property Chandy-Lamport assumes and plain RMI does not guarantee across
 *       different sending threads;</li>
 *   <li>a channel can be given a simulated latency, so in-transit messages become
 *       observable during a snapshot instead of always being recorded as empty.</li>
 * </ul>
 *
 * <p>This class is exported explicitly in {@link #startRegistryAndBind()} rather than by
 * extending {@code UnicastRemoteObject}, so the object is never reachable over RMI before
 * its fields are initialised, and {@link #shutdown()} can unexport it cleanly.</p>
 */
public abstract class AbstractProcess implements ProcessInterface {

    /** Queue sentinel telling a channel worker to stop. */
    private static final Object POISON = new Object();

    /** A Chandy-Lamport marker travelling on a channel. */
    private static final class Marker {
        final int senderId;
        final int[] senderVC;
        final int initiatorId;

        Marker(int senderId, int[] senderVC, int initiatorId) {
            this.senderId = senderId;
            this.senderVC = Arrays.copyOf(senderVC, senderVC.length);
            this.initiatorId = initiatorId;
        }
    }

    protected final int selfId;
    protected final String selfName;

    private final VectorClock vc;

    // ---- peer stubs -------------------------------------------------------
    private final Object peerLock = new Object();
    private final ProcessInterface[] peers;

    // ---- snapshot state: every field below is guarded by stateLock --------
    private final Object stateLock = new Object();
    private boolean snapshotInProgress;
    private int[] recordedVC;
    private final boolean[] channelClosed;
    private final int[][] markerVC;
    private final List<List<AppMessage>> channelLog;
    private String lastSnapshotReport = "(no snapshot taken yet)";

    /** Who started the snapshot currently being recorded, and therefore who collects it. */
    private int currentInitiator = -1;

    /** Filled only on the initiator, as the other processes push their finished states. */
    private final Map<Integer, int[]> collectedVC = new TreeMap<>();
    private final Map<Integer, String> collectedReport = new TreeMap<>();
    private String lastGlobalReport;

    // ---- per-channel FIFO delivery ---------------------------------------
    private final List<BlockingQueue<Object>> inbox;
    private final AtomicLongArray channelDelayMs;
    private final Thread[] workers;
    private volatile boolean running;

    private Registry registry;
    private volatile boolean exported;

    protected AbstractProcess(int selfId) {
        this.selfId = selfId;
        this.selfName = SystemConfig.name(selfId);
        this.vc = new VectorClock(SystemConfig.NUM_PROCESSES);
        this.peers = new ProcessInterface[SystemConfig.NUM_PROCESSES];
        this.channelClosed = new boolean[SystemConfig.NUM_PROCESSES];
        this.markerVC = new int[SystemConfig.NUM_PROCESSES][];
        this.channelLog = new ArrayList<>();
        this.inbox = new ArrayList<>();
        this.channelDelayMs = new AtomicLongArray(SystemConfig.NUM_PROCESSES);
        this.workers = new Thread[SystemConfig.NUM_PROCESSES];
        for (int i = 0; i < SystemConfig.NUM_PROCESSES; i++) {
            channelLog.add(new ArrayList<AppMessage>());
            inbox.add(new LinkedBlockingQueue<Object>());
            channelDelayMs.set(i, SystemConfig.channelDelayMs(i));
        }
    }

    // ---------------------------------------------------------------
    // RMI lifecycle
    // ---------------------------------------------------------------

    /** Exports this process, starts its own RMI registry, and begins draining channels. */
    public void startRegistryAndBind() throws RemoteException {
        SystemConfig.applyRmiHostname();
        int port = SystemConfig.port(selfId);

        ProcessInterface stub = (ProcessInterface) UnicastRemoteObject.exportObject(this, 0);
        exported = true;
        try {
            registry = LocateRegistry.createRegistry(port);
        } catch (ExportException e) {
            unexportSelfQuietly();
            throw new RemoteException("Port " + port + " is already in use. Is another "
                    + selfName + " process still running?", e);
        }
        registry.rebind(SystemConfig.name(selfId), stub);
        startChannelWorkers();

        Colors.line(Colors.GREEN + Colors.BOLD
                + "[" + SystemConfig.GROUP_LABEL + "] [" + selfName + "] RMI registry started on port " + port
                + " and bound as '" + SystemConfig.name(selfId) + "'" + Colors.END);
    }

    /**
     * Stops the channel workers and unexports the registry and this object so the JVM can
     * actually terminate. Without this, RMI keeps non-daemon threads alive and the process
     * hangs after the menu loop returns.
     */
    public void shutdown() {
        running = false;
        for (int j = 0; j < SystemConfig.NUM_PROCESSES; j++) {
            if (j != selfId) inbox.get(j).add(POISON);
        }
        for (int j = 0; j < SystemConfig.NUM_PROCESSES; j++) {
            Thread worker = workers[j];
            if (worker == null) continue;
            worker.interrupt();
            try {
                worker.join(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            workers[j] = null;
        }
        if (registry != null) {
            try {
                UnicastRemoteObject.unexportObject(registry, true);
            } catch (NoSuchObjectException ignored) {
                // already gone
            }
            registry = null;
        }
        unexportSelfQuietly();
    }

    private void unexportSelfQuietly() {
        if (!exported) return;
        try {
            UnicastRemoteObject.unexportObject(this, true);
        } catch (NoSuchObjectException ignored) {
            // already gone
        }
        exported = false;
    }

    /**
     * Patient lookup used when actually sending something: a peer may simply not have
     * started yet, so it retries with a backoff.
     */
    protected ProcessInterface getPeer(int otherId) {
        return resolvePeer(otherId, 5);
    }

    /**
     * Impatient lookup used by the reporting paths. They only want to know who is
     * reachable right now; retrying there would freeze the menu for tens of seconds
     * whenever a peer is down.
     */
    private ProcessInterface peekPeer(int otherId) {
        return resolvePeer(otherId, 1);
    }

    /** Lazily looks up (and caches) the stub for another process. */
    private ProcessInterface resolvePeer(int otherId, int maxAttempts) {
        synchronized (peerLock) {
            if (peers[otherId] != null) return peers[otherId];
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                try {
                    Registry reg = LocateRegistry.getRegistry(SystemConfig.HOST, SystemConfig.port(otherId));
                    ProcessInterface stub = (ProcessInterface) reg.lookup(SystemConfig.name(otherId));
                    peers[otherId] = stub;
                    return stub;
                } catch (RemoteException | NotBoundException e) {
                    if (attempt == maxAttempts) break; // no point sleeping after the last try
                    Colors.line(Colors.YELLOW + "[" + selfName + "] Waiting for "
                            + SystemConfig.name(otherId) + " to come online... ("
                            + attempt + "/" + maxAttempts + ")" + Colors.END);
                    try {
                        Thread.sleep(1500);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
            Colors.line(Colors.RED + Colors.BOLD + "[" + selfName + "] Could not reach "
                    + SystemConfig.name(otherId) + ". Is it running?" + Colors.END);
            return null;
        }
    }

    // ---------------------------------------------------------------
    // Local event logging
    // ---------------------------------------------------------------

    /** Call for a purely local/internal event (no message involved). */
    public void internalEvent(String description) {
        int[] stamped;
        synchronized (stateLock) {
            vc.tick(selfId);
            stamped = vc.snapshotArray();
        }
        logEvent("INTERNAL", description, stamped);
    }

    /** Sends an application message to another process, ticking the clock first. */
    public void sendEvent(int targetId, String description) {
        int[] stamped;
        synchronized (stateLock) {
            vc.tick(selfId);
            stamped = vc.snapshotArray();
        }
        logEvent("SEND -> " + SystemConfig.name(targetId), description, stamped);

        ProcessInterface target = getPeer(targetId);
        if (target == null) return;
        try {
            target.receiveMessage(new AppMessage(selfId, selfName, description, stamped));
        } catch (RemoteException e) {
            Colors.line(Colors.RED + "[" + selfName + "] Failed to deliver message: " + e.getMessage() + Colors.END);
        }
    }

    private void logEvent(String type, String description, int[] vcSnapshot) {
        Colors.line(Colors.BLUE + "[" + selfName + "] " + Colors.END
                + Colors.BOLD + type + Colors.END
                + "  \"" + description + "\"  "
                + Colors.CYAN + Colors.BOLD + "Vector Clock=" + Colors.END
                + Colors.CYAN + VectorClock.format(vcSnapshot) + Colors.END);
    }

    // ---------------------------------------------------------------
    // Inbound channels
    // ---------------------------------------------------------------

    @Override
    public void receiveMessage(AppMessage msg) throws RemoteException {
        enqueue(msg.senderId, msg);
    }

    @Override
    public void receiveMarker(int senderId, int[] senderVC, int initiatorId) throws RemoteException {
        enqueue(senderId, new Marker(senderId, senderVC, initiatorId));
    }

    private void enqueue(int from, Object item) throws RemoteException {
        if (from < 0 || from >= SystemConfig.NUM_PROCESSES || from == selfId) {
            throw new RemoteException("Invalid channel id " + from + " into " + selfName);
        }
        inbox.get(from).add(item);
    }

    /**
     * Simulated one-way latency for the channel from {@code fromId} into this process.
     * Applied by that channel's own worker, so ordering is preserved.
     */
    public void setChannelDelay(int fromId, long millis) {
        channelDelayMs.set(fromId, Math.max(0L, millis));
    }

    /** Items still queued on inbound channels. Used to detect quiescence. */
    public int pendingDeliveries() {
        int total = 0;
        for (int j = 0; j < SystemConfig.NUM_PROCESSES; j++) {
            if (j != selfId) total += inbox.get(j).size();
        }
        return total;
    }

    private void startChannelWorkers() {
        running = true;
        for (int j = 0; j < SystemConfig.NUM_PROCESSES; j++) {
            if (j == selfId) continue;
            final int from = j;
            Thread worker = new Thread(() -> channelLoop(from),
                    selfName + "-channel-from-" + SystemConfig.name(from));
            worker.setDaemon(true);
            workers[j] = worker;
            worker.start();
        }
    }

    private void channelLoop(int from) {
        while (running) {
            Object item;
            try {
                item = inbox.get(from).take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (item == POISON) return;

            long delay = channelDelayMs.get(from);
            if (delay > 0) {
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            if (item instanceof AppMessage) {
                deliverMessage((AppMessage) item);
            } else {
                deliverMarker((Marker) item);
            }
        }
    }

    private void deliverMessage(AppMessage msg) {
        int[] merged;
        boolean inTransit;
        synchronized (stateLock) {
            vc.receiveMerge(selfId, msg.vectorClock());
            merged = vc.snapshotArray();
            inTransit = snapshotInProgress && !channelClosed[msg.senderId];
            if (inTransit) channelLog.get(msg.senderId).add(msg);
        }

        logEvent("RECEIVE <- " + msg.senderName, msg.eventDescription, merged);
        if (inTransit) {
            Colors.line(Colors.HEADER + "   [snapshot] message recorded as IN-TRANSIT on channel "
                    + msg.senderName + " -> " + selfName + Colors.END);
        }
        onApplicationMessage(msg);
    }

    /**
     * Hook for subclasses to react to a delivered message. Never invoked while a lock is
     * held, so implementations may safely send messages of their own.
     */
    protected void onApplicationMessage(AppMessage msg) {
        // default: no reaction
    }

    // ---------------------------------------------------------------
    // Chandy-Lamport global snapshot algorithm
    // ---------------------------------------------------------------

    /** Called by the user on the initiator process to kick off a global snapshot. */
    public void initiateSnapshot() {
        List<String> out = new ArrayList<>();
        int[] markerToSend;
        synchronized (stateLock) {
            if (snapshotInProgress) {
                Colors.line(Colors.YELLOW + "[" + selfName + "] Snapshot already in progress." + Colors.END);
                return;
            }
            beginLocalRecording(out, selfId);
            markerToSend = recordedVC.clone();
        }
        Colors.title("[" + selfName + "] INITIATING GLOBAL SNAPSHOT (Chandy-Lamport)");
        Colors.block(out);
        sendMarkersToAll(markerToSend, selfId);
    }

    /** Marks the start of this process's participation. Caller must hold stateLock. */
    private void beginLocalRecording(List<String> out, int initiatorId) {
        recordedVC = vc.snapshotArray();
        snapshotInProgress = true;
        currentInitiator = initiatorId;
        collectedVC.clear();
        collectedReport.clear();
        lastGlobalReport = null;
        for (int j = 0; j < SystemConfig.NUM_PROCESSES; j++) {
            if (j == selfId) continue;
            channelClosed[j] = false;
            channelLog.get(j).clear();
            markerVC[j] = null;
        }
        out.add(Colors.GREEN + Colors.BOLD + "[" + selfName + "] Recorded own local state. VC="
                + VectorClock.format(recordedVC) + Colors.END);
    }

    private void deliverMarker(Marker marker) {
        List<String> out = new ArrayList<>();
        int[] markersToSend = null;
        String finishedReport = null;
        int[] finishedVC = null;
        int initiatorId;

        synchronized (stateLock) {
            out.add(Colors.HEADER + Colors.BOLD + "[" + selfName + "] Received MARKER from "
                    + SystemConfig.name(marker.senderId) + Colors.END);

            if (!snapshotInProgress) {
                // First marker: record own state; this channel is empty by the FIFO rule.
                beginLocalRecording(out, marker.initiatorId);
                channelClosed[marker.senderId] = true;
                markersToSend = recordedVC.clone();
            } else if (!channelClosed[marker.senderId]) {
                channelClosed[marker.senderId] = true;
                out.add(Colors.GREEN + "[" + selfName + "] Closed channel "
                        + SystemConfig.name(marker.senderId) + " -> " + selfName + " with "
                        + channelLog.get(marker.senderId).size()
                        + " in-transit message(s) recorded." + Colors.END);
            }
            markerVC[marker.senderId] = Arrays.copyOf(marker.senderVC, marker.senderVC.length);

            if (allChannelsClosed()) {
                finishedReport = buildReport();
                lastSnapshotReport = finishedReport;
                finishedVC = recordedVC.clone();
                snapshotInProgress = false;
            }
            initiatorId = currentInitiator;
        }

        Colors.block(out);
        if (markersToSend != null) sendMarkersToAll(markersToSend, initiatorId);
        if (finishedReport != null) {
            Colors.title("[" + selfName + "] LOCAL SNAPSHOT COMPLETE");
            Colors.line(Colors.WHITE + finishedReport + Colors.END);
            // Chandy-Lamport collection step: hand the finished local state to the initiator.
            pushLocalSnapshot(initiatorId, finishedVC, finishedReport);
        }
    }

    private void sendMarkersToAll(int[] markerVCToSend, int initiatorId) {
        for (int j = 0; j < SystemConfig.NUM_PROCESSES; j++) {
            if (j == selfId) continue;
            sendMarkerTo(j, markerVCToSend, initiatorId);
        }
    }

    private void sendMarkerTo(int targetId, int[] markerVCToSend, int initiatorId) {
        ProcessInterface target = getPeer(targetId);
        if (target == null) return;
        try {
            target.receiveMarker(selfId, markerVCToSend, initiatorId);
            Colors.line(Colors.GREEN + "[" + selfName + "] Sent MARKER -> "
                    + SystemConfig.name(targetId) + Colors.END);
        } catch (RemoteException e) {
            Colors.line(Colors.RED + "[" + selfName + "] Failed to send marker to "
                    + SystemConfig.name(targetId) + ": " + e.getMessage() + Colors.END);
        }
    }

    /** Sends this process's finished local snapshot to whoever initiated the snapshot. */
    private void pushLocalSnapshot(int initiatorId, int[] recorded, String localReport) {
        if (initiatorId < 0 || recorded == null) return;
        if (initiatorId == selfId) {
            collectLocalSnapshot(selfId, recorded, localReport);
            return;
        }
        ProcessInterface initiator = getPeer(initiatorId);
        if (initiator == null) return;
        try {
            initiator.collectLocalSnapshot(selfId, recorded, localReport);
            Colors.line(Colors.GREEN + "[" + selfName + "] Sent local snapshot -> "
                    + SystemConfig.name(initiatorId) + Colors.END);
        } catch (RemoteException e) {
            Colors.line(Colors.RED + "[" + selfName + "] Failed to send local snapshot to "
                    + SystemConfig.name(initiatorId) + ": " + e.getMessage() + Colors.END);
        }
    }

    /**
     * Initiator side of the collection step. Counts incoming local snapshots; the global
     * snapshot is complete, and printable, exactly when one has arrived from every process.
     */
    @Override
    public void collectLocalSnapshot(int fromId, int[] recorded, String localReport) {
        String globalReport = null;
        int have;
        synchronized (stateLock) {
            collectedVC.put(fromId, Arrays.copyOf(recorded, recorded.length));
            collectedReport.put(fromId, localReport);
            have = collectedReport.size();
            if (have == SystemConfig.NUM_PROCESSES) {
                globalReport = buildGlobalReport();
                lastGlobalReport = globalReport;
            }
        }

        if (globalReport == null) {
            Colors.line(Colors.HEADER + "[" + selfName + "] Collected local snapshot from "
                    + SystemConfig.name(fromId) + "  (" + have + "/" + SystemConfig.NUM_PROCESSES + ")" + Colors.END);
        } else {
            Colors.title("[" + selfName + "] GLOBAL SNAPSHOT COMPLETE  ("
                    + have + "/" + SystemConfig.NUM_PROCESSES + " local states collected)");
            Colors.line(Colors.WHITE + globalReport + Colors.END);
        }
    }

    /** Caller must hold stateLock. */
    private boolean allChannelsClosed() {
        for (int j = 0; j < SystemConfig.NUM_PROCESSES; j++) {
            if (j == selfId) continue;
            if (!channelClosed[j]) return false;
        }
        return true;
    }

    /** Caller must hold stateLock. */
    private String buildReport() {
        StringBuilder sb = new StringBuilder();
        sb.append("Process ").append(selfName).append(" | Recorded VC = ")
          .append(VectorClock.format(recordedVC)).append("\n");
        for (int j = 0; j < SystemConfig.NUM_PROCESSES; j++) {
            if (j == selfId) continue;
            sb.append("   Channel ").append(SystemConfig.name(j)).append(" -> ").append(selfName).append(" : ");
            List<AppMessage> log = channelLog.get(j);
            if (log.isEmpty()) {
                sb.append("empty");
            } else {
                sb.append(log.size()).append(" message(s) in transit -> ");
                for (AppMessage m : log) sb.append("[").append(m.eventDescription).append("] ");
            }
            if (markerVC[j] != null) {
                sb.append("  (marker VC ").append(VectorClock.format(markerVC[j])).append(")");
            }
            sb.append("\n");
        }
        return sb.toString();
    }

    @Override
    public String getSnapshotReport() {
        synchronized (stateLock) {
            return lastSnapshotReport;
        }
    }

    @Override
    public int[] recordedVectorClock() {
        synchronized (stateLock) {
            return recordedVC == null ? null : Arrays.copyOf(recordedVC, recordedVC.length);
        }
    }

    @Override
    public String health() {
        return selfName + " is healthy. Current VC=" + VectorClock.format(currentVC());
    }

    public int[] currentVC() {
        synchronized (stateLock) {
            return vc.snapshotArray();
        }
    }

    @Override
    public boolean snapshotInProgress() {
        synchronized (stateLock) {
            return snapshotInProgress;
        }
    }

    @Override
    public String getGlobalSnapshotReport() {
        synchronized (stateLock) {
            return lastGlobalReport;
        }
    }

    /**
     * Assembles the four collected local snapshots into the global state.
     * Caller must hold stateLock, and every process must already have reported.
     */
    private String buildGlobalReport() {
        int[][] cut = new int[SystemConfig.NUM_PROCESSES][];
        for (Map.Entry<Integer, int[]> entry : collectedVC.entrySet()) {
            cut[entry.getKey()] = entry.getValue();
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < SystemConfig.NUM_PROCESSES; i++) {
            String report = collectedReport.get(i);
            sb.append(report != null ? report
                    : "Process " + SystemConfig.name(i) + " : NOT COLLECTED\n");
            sb.append("\n");
        }
        sb.append(cutAnalysis(cut));
        return sb.toString();
    }

    /**
     * Pairwise causal relations between the recorded states, plus the consistent-cut check:
     * what process i recorded about j must never exceed what j recorded about itself, or the
     * cut would contain a receive whose send falls outside it.
     */
    private static String cutAnalysis(int[][] cut) {
        int n = SystemConfig.NUM_PROCESSES;
        StringBuilder sb = new StringBuilder();
        sb.append("Recorded-state relations  (-> happened-before, <- after, || concurrent):\n");

        boolean complete = true;
        for (int i = 0; i < n; i++) {
            if (cut[i] == null) complete = false;
        }
        for (int a = 0; a < n; a++) {
            for (int b = a + 1; b < n; b++) {
                if (cut[a] == null || cut[b] == null) continue;
                sb.append("   ").append(SystemConfig.name(a)).append(" ").append(VectorClock.format(cut[a]))
                  .append("  ").append(VectorClock.relation(cut[a], cut[b])).append("  ")
                  .append(SystemConfig.name(b)).append(" ").append(VectorClock.format(cut[b])).append("\n");
            }
        }
        if (!complete) {
            sb.append("Cut is INCOMPLETE: not every process reported, so no verdict is given.\n");
            return sb.toString();
        }

        boolean consistent = true;
        outer:
        for (int i = 0; i < n; i++) {
            for (int j = 0; j < n; j++) {
                if (cut[i][j] > cut[j][j]) {
                    consistent = false;
                    break outer;
                }
            }
        }
        sb.append(consistent
                ? "Cut is CONSISTENT: no recorded state depends on an unrecorded event.\n"
                : "Cut is INCONSISTENT.\n");
        return sb.toString();
    }

    // ---------------------------------------------------------------
    // Consolidated report
    // ---------------------------------------------------------------

    /**
     * Re-prints the assembled global snapshot. The initiator holds it; any other terminal
     * asks around for it. This never assembles a partial state of its own: if no initiator
     * has finished collecting, it says so rather than printing something that looks whole.
     */
    public void printConsolidatedReport() {
        Colors.title("CONSOLIDATED GLOBAL SNAPSHOT REPORT");

        String assembled;
        int collected;
        boolean recording;
        synchronized (stateLock) {
            assembled = lastGlobalReport;
            collected = collectedReport.size();
            recording = snapshotInProgress;
        }

        if (assembled == null) {
            for (int j = 0; j < SystemConfig.NUM_PROCESSES && assembled == null; j++) {
                if (j == selfId) continue;
                ProcessInterface peer = peekPeer(j);
                if (peer == null) continue;
                try {
                    assembled = peer.getGlobalSnapshotReport();
                    if (assembled != null) {
                        Colors.line(Colors.CYAN + "(assembled by " + SystemConfig.name(j) + ")" + Colors.END);
                    }
                } catch (RemoteException e) {
                    Colors.line(Colors.RED + "Could not reach " + SystemConfig.name(j) + Colors.END);
                }
            }
        }

        if (assembled != null) {
            Colors.line(Colors.WHITE + assembled + Colors.END);
        } else if (recording || collected > 0) {
            Colors.line(Colors.YELLOW + "Snapshot still running: " + collected + "/"
                    + SystemConfig.NUM_PROCESSES + " local states collected so far." + Colors.END);
        } else {
            Colors.line(Colors.YELLOW
                    + "No global snapshot has been assembled yet. Press 33 on any process." + Colors.END);
        }
        printLiveness();
    }

    private void printLiveness() {
        Colors.line(Colors.CYAN + Colors.BOLD + "Liveness:" + Colors.END);
        for (int j = 0; j < SystemConfig.NUM_PROCESSES; j++) {
            if (j == selfId) {
                Colors.line("   " + health());
                continue;
            }
            ProcessInterface peer = peekPeer(j);
            String status;
            if (peer == null) {
                status = SystemConfig.name(j) + " unreachable";
            } else {
                try {
                    status = peer.health();
                } catch (RemoteException e) {
                    status = SystemConfig.name(j) + " unreachable";
                }
            }
            Colors.line("   " + status);
        }
    }

}
