package common;

import java.rmi.Remote;
import java.rmi.RemoteException;

/** Remote interface every distributed process exposes over RMI. */
public interface ProcessInterface extends Remote {

    /**
     * Deliver an application-level order/delivery event message.
     *
     * <p>The call returns as soon as the message is queued on the receiving process's
     * channel; delivery happens on that channel's own FIFO worker thread. Keeping the
     * remote call short is what stops a receiver's reaction from blocking its sender.</p>
     */
    void receiveMessage(AppMessage msg) throws RemoteException;

    /**
     * Deliver a Chandy-Lamport snapshot MARKER on the channel from {@code senderId}.
     * Queued on the same per-channel FIFO as application messages, which is what gives
     * the algorithm the ordered-channel property it assumes.
     *
     * @param senderId    id of the process the marker arrived from
     * @param senderVC    the vector clock of the sender at the moment it recorded its state
     * @param initiatorId the process that started this snapshot, carried along so every
     *                    participant knows where to push its finished local state
     */
    void receiveMarker(int senderId, int[] senderVC, int initiatorId) throws RemoteException;

    /**
     * Push a finished local snapshot to the initiator: the Chandy-Lamport collection step.
     * The initiator counts these, and once it holds one from every process the global
     * snapshot is complete and it prints the assembled global state.
     */
    void collectLocalSnapshot(int fromId, int[] recordedVC, String localReport) throws RemoteException;

    /** True while this process is still recording, i.e. its local snapshot is unfinished. */
    boolean snapshotInProgress() throws RemoteException;

    /** Simple liveness check. */
    String health() throws RemoteException;

    /** Human-readable report of this process's most recently completed local snapshot. */
    String getSnapshotReport() throws RemoteException;

    /** The local state recorded by the most recent snapshot, or null if none has run. */
    int[] recordedVectorClock() throws RemoteException;

    /**
     * The last fully assembled global snapshot, or null if this process has never acted as
     * an initiator. Only the initiator collects.
     */
    String getGlobalSnapshotReport() throws RemoteException;
}
