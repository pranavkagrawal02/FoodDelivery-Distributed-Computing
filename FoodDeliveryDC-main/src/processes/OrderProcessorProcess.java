package processes;

import common.*;
import java.util.Scanner;

public class OrderProcessorProcess extends AbstractProcess {

    public OrderProcessorProcess() {
        super(SystemConfig.ORDER_PROCESSOR);
    }

    public static void main(String[] args) throws Exception {
        OrderProcessorProcess self = new OrderProcessorProcess();
        self.startRegistryAndBind();
        try {
            self.runMenu();
        } finally {
            self.shutdown();
        }
    }

    /**
     * Runs on the delivering channel worker with no lock held, so the outgoing sends below
     * cannot block against a peer calling into this process at the same time.
     */
    @Override
    protected void onApplicationMessage(AppMessage msg) {
        String desc = msg.eventDescription.toLowerCase();
        if (desc.contains("order declined")) {
            internalEvent("Order Processor starting refund");
            internalEvent("Order Processor processed refund");
            sendEvent(SystemConfig.CUSTOMER, "Order Cancelled");
            sendEvent(SystemConfig.CUSTOMER, "Payment Refunded");
        } else if (desc.contains("order ready")) {
            internalEvent("Order Processor searching for delivery partner");
            sendEvent(SystemConfig.DELIVERY_PARTNER, "Delivery Request");
        } else if (desc.contains("delivery completed")) {
            internalEvent("Order Processor marked order DELIVERED");
            sendEvent(SystemConfig.CUSTOMER, "Order Completed");
        }
    }

    private void runMenu() {
        try (Scanner sc = new Scanner(System.in)) {
            menuLoop(sc);
        }
    }

    private void menuLoop(Scanner sc) {
        while (true) {
            Colors.menu("ORDER PROCESSOR MENU  |  Current VC = " + VectorClock.format(currentVC()),
                    "1. Internal: Validate order",
                    "2. Internal: Process payment",
                    "3. Payment successful (notify Customer and Restaurant)",
                    "4. Payment failed (notify Customer)",
                    "6. Show my last known snapshot report",
                    "7. Print CONSOLIDATED snapshot report",
                    "",
                    "33. Initiate GLOBAL SNAPSHOT (Chandy-Lamport)",
                    "0. Exit",
                    "");
            String choice = sc.nextLine().trim();

            switch (choice) {
                case "1":
                    internalEvent("Order Processor validating order");
                    break;
                case "2":
                    internalEvent("Order Processor processing payment");
                    break;
                case "3":
                    sendEvent(SystemConfig.CUSTOMER, "Payment Successful");
                    internalEvent("Order Processor marking payment successful");
                    sendEvent(SystemConfig.RESTAURANT, "Forwarded order after successful payment");
                    break;
                case "4":
                    sendEvent(SystemConfig.CUSTOMER, "Payment Failed");
                    internalEvent("Order Processor marking order PAYMENT_FAILED");
                    break;
                case "33":
                    initiateSnapshot();
                    break;
                case "6":
                    Colors.line(Colors.WHITE + getSnapshotReport() + Colors.END);
                    break;
                case "7":
                    printConsolidatedReport();
                    break;
                case "0":
                    Colors.line("Exiting Order Processor process.");
                    return;
                default:
                    Colors.line(Colors.RED + "Invalid choice." + Colors.END);
            }
        }
    }
}
