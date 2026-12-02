package processes;

import common.*;
import java.util.Scanner;

public class CustomerProcess extends AbstractProcess {

    public CustomerProcess() {
        super(SystemConfig.CUSTOMER);
    }

    public static void main(String[] args) throws Exception {
        CustomerProcess self = new CustomerProcess();
        self.startRegistryAndBind();
        try {
            self.runMenu();
        } finally {
            self.shutdown();
        }
    }

    @Override
    protected void onApplicationMessage(AppMessage msg) {
        if (msg.eventDescription.toLowerCase().contains("delivered")) {
            Colors.line(Colors.GREEN + Colors.BOLD
                    + "[Customer] Your order has arrived! Enjoy your meal." + Colors.END);
        }
    }

    private void runMenu() {
        try (Scanner sc = new Scanner(System.in)) {
            menuLoop(sc);
        }
    }

    private void menuLoop(Scanner sc) {
        while (true) {
            Colors.menu("CUSTOMER MENU  |  Current VC = " + VectorClock.format(currentVC()),
                    "1. Internal: Browse menu",
                    "2. Internal: Select Pizza",
                    "3. Internal: Confirm address",
                    "4. SEND: Place order",
                    "6. Show my last known snapshot report",
                    "7. Print CONSOLIDATED snapshot report",
                    "",
                    "33. Initiate GLOBAL SNAPSHOT (Chandy-Lamport)",
                    "0. Exit",
                    "");
            String choice = sc.nextLine().trim();

            switch (choice) {
                case "1":
                    internalEvent("Customer browsing the menu");
                    break;
                case "2":
                    internalEvent("Customer selected Pizza");
                    break;
                case "3":
                    internalEvent("Customer confirmed delivery address");
                    break;
                case "4":
                    sendEvent(SystemConfig.ORDER_PROCESSOR, "New order placed: Pizza");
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
                    Colors.line("Exiting Customer process.");
                    return;
                default:
                    Colors.line(Colors.RED + "Invalid choice." + Colors.END);
            }
        }
    }
}
