# Distributed Food Delivery System - Group 33
### Vector Clocks and Chandy-Lamport Global Snapshot

## Project overview

This project simulates a food-delivery system using four independent Java processes,
each running in its own JVM and communicating through Java RMI.

| Process | Port | Responsibility |
|---|---:|---|
| CustomerProcess | 1100 | Builds and places an order; receives updates |
| RestaurantProcess | 1101 | Checks materials, prepares, and accepts or declines the order |
| DeliveryPartnerProcess | 1102 | Reports active status, pickup, travel, and delivery |
| OrderProcessorProcess | 1103 | Validates payment, coordinates the order, refunds, and completion |

Every process owns a four-entry vector clock. Internal, send, and receive events print
their vector timestamp. Any process can initiate the global snapshot by entering option
`33`.

This demonstration is branded for **Group 33**. Use menu option `33` in any process to
initiate the global snapshot.

## Compile

From the `src/` directory:
```bash
javac -d out common/*.java processes/*.java test/*.java
```

Compiles clean on JDK 11+ with `-Xlint:all` (no warnings).

## Run four separate processes

Open four separate terminals. Run one command in each terminal:

### Terminal 1 - Order Processor

```bash
cd ~/Downloads/FoodDeliveryDC/FoodDeliveryDC_VectorClocks_Snapshot/src/out
java -cp . processes.OrderProcessorProcess
```

### Terminal 2 - Restaurant

```bash
cd ~/Downloads/FoodDeliveryDC/FoodDeliveryDC_VectorClocks_Snapshot/src/out
java -cp . processes.RestaurantProcess
```

### Terminal 3 - Delivery Partner

```bash
cd ~/Downloads/FoodDeliveryDC/FoodDeliveryDC_VectorClocks_Snapshot/src/out
java -cp . processes.DeliveryPartnerProcess
```

### Terminal 4 - Customer

```bash
cd ~/Downloads/FoodDeliveryDC/FoodDeliveryDC_VectorClocks_Snapshot/src/out
java -cp . processes.CustomerProcess
```

Keep all four terminals open. The processes use ports `1100` through `1103` on
`localhost`. For multiple computers, update `HOST` in `common/SystemConfig.java` and
configure the firewall for these ports.

## Logical order flow

```text
Customer -> Order Processor: New order placed
Order Processor: Validate order and process payment
Order Processor -> Customer: Payment Successful
Order Processor -> Restaurant: Forwarded order after successful payment
Restaurant: Check materials and prepare the order
Restaurant -> Order Processor: Order Ready
Order Processor: Search for delivery partner
Order Processor -> Delivery Partner: Delivery Request
Delivery Partner -> Order Processor: Delivery Partner is active and available
Delivery Partner -> Order Processor: Order Picked Up
Delivery Partner -> Customer: Order On The Way
Delivery Partner -> Customer: Order Delivered
Delivery Partner -> Order Processor: Delivery Completed
Order Processor -> Customer: Order Completed
```

## Process flow diagram

```mermaid
flowchart TD
  C[Customer Process] -->|Place Order| O[Order Processor]
  O -->|Payment Successful| C
  O -->|Forwarded Order| R[Restaurant Process]
  R -->|Order Ready| O
  O -->|Delivery Request| D[Delivery Partner Process]
  D -->|Active / Available| O
  D -->|Order Picked Up| O
  D -->|Order On The Way| C
  D -->|Order Delivered| C
  D -->|Delivery Completed| O
  O -->|Order Completed| C

  O -.->|Payment Failed| PF[Payment Failure]
  PF -.-> C
  R -.->|Order Declined| OD[Restaurant Decline]
  OD -.-> O
  O -.->|Cancel and Refund| C
```

## Detailed event sequence

```mermaid
sequenceDiagram
  autonumber
  participant C as Customer (CP)
  participant O as Order Processor (OPM)
  participant R as Restaurant (RP)
  participant D as Delivery Partner (DP)

  C->>C: INTERNAL Browse Menu
  C->>C: INTERNAL Select Pizza
  C->>C: INTERNAL Confirm Address
  C->>O: SEND New order placed
  O->>O: RECEIVE New Order
  O->>O: INTERNAL Validate Order
  O->>O: INTERNAL Process Payment

  alt Payment failed
    O->>C: SEND Payment Failed
    O->>O: INTERNAL Mark Order PAYMENT_FAILED
  else Payment successful
    O->>C: SEND Payment Successful
    O->>O: INTERNAL Mark Payment Successful
    O->>R: SEND Forwarded order
    R->>R: RECEIVE Order
    R->>R: INTERNAL Check Material

    alt Materials unavailable
      R->>O: SEND Order Declined
      O->>O: RECEIVE Order Declined
      O->>O: INTERNAL Start Refund
      O->>O: INTERNAL Refund Processed
      O->>C: SEND Order Cancelled
      O->>C: SEND Payment Refunded
    else Materials available
      R->>R: INTERNAL Start Preparation
      R->>R: INTERNAL Prepare Ingredients
      R->>R: INTERNAL Cook Order
      R->>R: INTERNAL Pack Order
      R->>O: SEND Order Ready
      O->>O: RECEIVE Order Ready
      O->>O: INTERNAL Search Delivery Partner
      O->>D: SEND Delivery Request
      D->>D: RECEIVE Delivery Request
      D->>O: SEND Delivery Partner is active and available
      D->>O: SEND Order Picked Up
      D->>C: SEND Order On The Way
      D->>C: SEND Order Delivered
      D->>O: SEND Delivery Completed
      O->>O: RECEIVE Delivery Completed
      O->>O: INTERNAL Mark Order DELIVERED
      O->>C: SEND Order Completed
    end
  end
```

The labels `INTERNAL`, `SEND`, and `RECEIVE` correspond to the event types printed by
the Java terminals. Each event also prints its current vector clock.

## Suggested successful demo

1. **Customer:** choose `1`, `2`, `3`, and `4` to browse, select Pizza, confirm the address, and place the order.
2. **Order Processor:** choose `1` to validate the order, then `2` to process payment.
3. **Order Processor:** choose `3` for Payment Successful. This notifies Customer and forwards the order to Restaurant.
4. **Delivery Partner:** choose `1` to send its active and available status to Order Processor.
5. **Restaurant:** after the forwarded-order receive message appears, choose `1`, `3`, `4`, `5`, `6`, `7`, and `8`.
6. **Delivery Partner:** choose `2` for pickup, `3` for on-the-way, and `4` for delivered.

### Payment failure branch

Instead of Order Processor option `3`, choose option `4`. The Customer receives
`Payment Failed`, and Order Processor records `PAYMENT_FAILED`. The restaurant should
not be started for this branch.

### Restaurant decline branch

After the restaurant receives the forwarded order, choose option `2`. The restaurant
sends `Order Declined`; Order Processor starts and processes the refund, then sends
`Order Cancelled` and `Payment Refunded` to Customer.

## Global snapshot

Enter option `33` in **any one** of the four terminals. The initiating process records
its local state and sends markers to the other three processes. Each receiving process
records its state, forwards markers, and closes each incoming channel when its marker
arrives.

### Local vs global — what each terminal prints

Only the initiator prints `INITIATING GLOBAL SNAPSHOT`. Every process, the initiator
included, ends its own part with `LOCAL SNAPSHOT COMPLETE`: that is the strongest claim a
single process can make, because it only ever knows its own recorded state plus its three
incoming channels. No process can tell when the other three have finished.

The global state is then assembled by the **collection step**, exactly as the textbook has
it. Markers carry the initiator's id, so when a process finishes its local snapshot it
pushes `(recorded VC, local report)` back to whoever started the snapshot. The initiator
counts, and on the fourth it prints the assembled global state by itself — no menu option
required:

```text
[OrderProcessor] Collected local snapshot from DeliveryPartner  (1/4)
[OrderProcessor] Collected local snapshot from Restaurant  (2/4)
[OrderProcessor] Collected local snapshot from OrderProcessor  (3/4)
GROUP 33  |  [OrderProcessor] GLOBAL SNAPSHOT COMPLETE  (4/4 local states collected)
```

followed by all four local snapshots, the pairwise causal relations between the recorded
states (`->`, `<-`, `||`), and a `Cut is CONSISTENT` verdict.

This is how real systems do it too: Flink's checkpoint coordinator, and coordinated MPI
checkpointing, both have participants ack to a coordinator that counts.

Because the count gates the print, a partial global state can never be displayed as if it
were whole. The consolidated-report option is now only a convenience — it re-prints the
assembled snapshot from whichever process initiated it, and if none has finished it says
so (`Snapshot still running: 3/4 local states collected so far`) instead of inventing a
verdict from incomplete data.

### Seeing messages actually in transit

By default every channel delivers instantly, so each channel is recorded as `empty` — a
correct snapshot, just an uninteresting one. Slow down **one** channel to open a real
window. Start the Customer terminal with a 20-second delay on the channel coming from the
Delivery Partner (process id `2`):

```bash
java -Dfd.channelDelayFrom.2=20000 -cp . processes.CustomerProcess
```

Delay one channel, not all of them: `-Dfd.channelDelayMs` slows the markers too, so the
receiver would record its state *after* the message and catch nothing.

Then:

1. **Delivery Partner:** choose `3` — `Order On The Way` enters the slow channel.
2. **Order Processor:** choose `33` within the 20 seconds.

The Customer records its state immediately (the Order Processor's marker is not delayed),
the slow message lands and prints `[snapshot] message recorded as IN-TRANSIT`, and the
Delivery Partner's marker — which queued behind it on the same channel — closes it. The
Customer's report then reads:

```text
   Channel DeliveryPartner -> Customer : 1 message(s) in transit -> [Order On The Way]
```

### Deadlock and ordering

Both were fixed by giving every process one inbound FIFO queue per peer, each drained by
its own worker thread. A remote call now only enqueues and returns immediately, so:

- a process reacting to a message (the Order Processor auto-replies, for instance) can no
  longer block against a peer calling into it at the same moment;
- messages and markers on a given channel are delivered strictly in order, which is the
  FIFO property Chandy-Lamport assumes. Plain RMI does not guarantee it across different
  sending threads, and this demo has exactly that (markers from the menu thread, replies
  from a delivery thread).

Choosing `0. Exit` now genuinely terminates the JVM: the process unexports itself and its
registry, instead of leaving RMI's non-daemon threads running forever.

## Vector clocks and concurrency

On send, a process increments its own clock and attaches the result to the message. On
receive, it merges the incoming clock component by component and increments its own slot.
Two events are concurrent when neither vector clock happened before the other.

For a demo pair, perform a Customer local event and the Delivery Partner active-status
send independently before either process receives a message caused by the other. Compare
the two printed `VC=[...]` values.

## What to put in your report
- Screenshots/log excerpts of each event with its vector timestamp (just copy from the terminal
  output — it's already labeled INTERNAL / SEND / RECEIVE with `VC=[...]`).
- The concurrent pair you identified in step 2, with both vectors shown side by side, and a
  one-line justification (neither is ≤ the other in all four positions). The consolidated
  report now prints this for you: every pair of recorded states is labelled `->`, `<-` or
  `||`.
- The consolidated snapshot report from step 6 (each process's state + each channel's recorded
  in-transit messages). Run with `-Dfd.channelDelayMs=1200` if you want a channel that shows
  a real in-transit message rather than `empty`.
- A short paragraph on consistency: since every message that shows up as "received" in some
  process's channel log was also genuinely sent before that sender recorded its own state
  (guaranteed by the per-channel FIFO delivery queues + immediate marker-after-record), the
  captured global state is consistent — no "orphan" receives without a matching send. The
  report ends with an explicit `Cut is CONSISTENT` verdict computed from the four recorded
  vectors.

## Automated tests

```bash
cd src
java -cp out test.TestRunner
```

Each integration test starts a real four-process cluster over real RMI on its own port
range (21100+, so it never collides with a demo running on 1100-1103) and shuts it down
afterwards. 72 checks, about 3 seconds:

| Test | What it proves |
|---|---|
| 1. Vector clock rules | tick / merge / happened-before / concurrent, defensive copies, length validation |
| 2. Causality across processes | a send at `[4,0,0,0]` is received at `[4,0,0,1]` and happened-before holds |
| 3. Concurrent event detection | two uncommunicated local events come out as `\|\|` |
| 4. Full order flow + snapshot | exact per-process event counts (8/8/6/14) for the documented demo, two consecutive snapshots, both cuts consistent, initiator assembles the global state automatically, non-initiators hold none |
| 5. In-transit capture | with a delayed channel, a message really is recorded in flight and reaches the assembled global snapshot |
| 6. Concurrent load | 360 simultaneous cross-messages complete — the deadlock regression test |
| 7. Shutdown | the RMI port is actually released after exit |

The consistency check in tests 4 and 5 is the standard one: for every pair `(i, j)`, what
process `i` recorded about `j` must not exceed what `j` recorded about itself, or the cut
would contain a receive whose send falls outside it.

## Design notes
- **Vector clock rule implemented:** on send, increment own slot then attach the clock; on
  receive, take component-wise max with the incoming clock, then increment own slot
  (`common/VectorClock.java`).
- **Snapshot channel-recording rule:** a process starts "recording" a channel the moment it
  itself starts the snapshot (either by initiating it or by receiving its first marker); the
  channel the *first* marker arrived on is recorded as empty (per Chandy-Lamport's FIFO
  assumption), and every other incoming channel is recorded until its own marker arrives.
- **Per-channel FIFO delivery:** each process holds one inbound queue per peer, drained by
  one worker thread. Remote calls only enqueue. This is what supplies the ordered-channel
  guarantee the algorithm assumes, keeps a receiver's reaction from blocking its sender, and
  makes a simulated channel latency possible.
- **All snapshot state is guarded by a single lock**, and no remote call is ever made while
  holding it. Reports are built inside the lock and printed outside it.
- **Collection is push-to-initiator**, per the textbook. Markers carry the initiator id so
  every participant knows where to report; the initiator prints only once it holds all
  `NUM_PROCESSES` local states, which is what makes "global snapshot complete" a claim it
  can actually justify.
- **Peer lookup has two modes.** Sending uses a patient lookup that retries, because a peer
  may not have started yet. The reporting paths use a single-attempt lookup: they only want
  to know who is reachable now, and retrying there froze the menu for ~45 seconds whenever a
  peer was down.
- This is a **fully-connected topology** (every process can message every other process
  directly), so the snapshot is complete once a process has received exactly one marker from
  each of the other 3 processes.
- The menu-driven design means *you* control causal ordering during the demo — that's a feature,
  not a bug, since it lets you narrate exactly which event causes which on camera. Just be sure
  to wait for a receive to print before triggering the "next step" event on that process, or
  you'll get a real (and interesting, but harder to narrate) race.

## Files
```
src/
  common/
    VectorClock.java        - vector clock rules (tick, merge, happened-before, concurrent)
    Colors.java             - ANSI formatting; also serialises console output between threads
    AppMessage.java         - serializable message passed between processes
    ProcessInterface.java   - RMI remote interface (receiveMessage, receiveMarker, etc.)
    SystemConfig.java       - process ids, names, ports (-Dfd.host / -Dfd.basePort)
    AbstractProcess.java    - RMI plumbing, per-channel FIFO delivery, snapshot algorithm
  processes/
    CustomerProcess.java
    RestaurantProcess.java
    DeliveryPartnerProcess.java
    OrderProcessorProcess.java
  test/
    Assert.java             - tiny zero-dependency assertion helper
    TestRunner.java         - the suite described above (java -cp out test.TestRunner)
```

### System properties

| Property | Default | Purpose |
|---|---|---|
| `fd.host` | `localhost` | Bind/lookup host. Non-local values also set `java.rmi.server.hostname`, which a multi-machine run needs or peers get stubs pointing at 127.0.0.1. |
| `fd.basePort` | `1100` | Process *i* listens on `basePort + i`. |
| `fd.channelDelayMs` | `0` | Simulated one-way channel latency. |
| `fd.quiet` | `false` | Suppress process chatter. |
