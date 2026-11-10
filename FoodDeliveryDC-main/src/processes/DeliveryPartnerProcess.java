package processes;

import common.*;
import java.util.Scanner;

public class DeliveryPartnerProcess extends AbstractProcess {

    public DeliveryPartnerProcess() {
        super(SystemConfig.DELIVERY_PARTNER);
    }

    public static void main(String[] args) throws Exception {
        DeliveryPartnerProcess self = new DeliveryPartnerProcess();
        self.startRegistryAndBind();
        try {
            self.runMenu();
        } finally {
            self.shutdown();
        }
    }

    private void runMenu() {
        try (Scanner sc = new Scanner(System.in)) {
            menuLoop(sc);
        }
    }

    private void menuLoop(Scanner sc) {
        while (true) {
            Colors.menu("DELIVERY PARTNER MENU  |  Current VC = " + VectorClock.format(currentVC()),
                    "1. SEND: Delivery Partner Active (notify Order Processor)",
                    "2. SEND: Order Picked Up (notify Order Processor)",
                    "3. SEND: Order On The Way (notify Customer)",
                    "4. SEND: Order Delivered (notify Customer and Order Processor)",
                    "5. Show my last known snapshot report",
                    "6. Print CONSOLIDATED snapshot report",
                    "",
                    "33. Initiate GLOBAL SNAPSHOT (Chandy-Lamport)",
                    "0. Exit",
                    "");
            String choice = sc.nextLine().trim();

            switch (choice) {
                case "1":
                    sendEvent(SystemConfig.ORDER_PROCESSOR, "Delivery Partner is active and available");
                    break;
                case "2":
                    sendEvent(SystemConfig.ORDER_PROCESSOR, "Order Picked Up");
                    break;
                case "3":
                    sendEvent(SystemConfig.CUSTOMER, "Order On The Way");
                    break;
                case "4":
                    sendEvent(SystemConfig.CUSTOMER, "Order Delivered");
                    sendEvent(SystemConfig.ORDER_PROCESSOR, "Delivery Completed");
                    break;
                case "33":
                    initiateSnapshot();
                    break;
                case "5":
                    Colors.line(Colors.WHITE + getSnapshotReport() + Colors.END);
                    break;
                case "6":
                    printConsolidatedReport();
                    break;
                case "0":
                    Colors.line("Exiting Delivery Partner process.");
                    return;
                default:
                    Colors.line(Colors.RED + "Invalid choice." + Colors.END);
            }
        }
    }
}
