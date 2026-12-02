package processes;

import common.*;
import java.util.Scanner;

public class RestaurantProcess extends AbstractProcess {

    public RestaurantProcess() {
        super(SystemConfig.RESTAURANT);
    }

    public static void main(String[] args) throws Exception {
        RestaurantProcess self = new RestaurantProcess();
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
            Colors.menu("RESTAURANT MENU  |  Current VC = " + VectorClock.format(currentVC()),
                    "1. RECEIVE: Order / Internal: Check material",
                    "2. Materials unavailable (SEND: Order Declined)",
                    "3. Materials available",
                    "4. Internal: Start preparation",
                    "5. Internal: Prepare ingredients",
                    "6. Internal: Cook order",
                    "7. Internal: Pack order",
                    "8. SEND: Order Ready",
                    "10. Show my last known snapshot report",
                    "11. Print CONSOLIDATED snapshot report",
                    "",
                    "33. Initiate GLOBAL SNAPSHOT (Chandy-Lamport)",
                    "0. Exit",
                    "");
            String choice = sc.nextLine().trim();

            switch (choice) {
                case "1":
                    internalEvent("Restaurant received order and checked material");
                    break;
                case "2":
                    sendEvent(SystemConfig.ORDER_PROCESSOR, "Order Declined: materials unavailable");
                    break;
                case "3":
                    internalEvent("Restaurant confirmed materials available");
                    break;
                case "4":
                    internalEvent("Restaurant started preparation");
                    break;
                case "5":
                    internalEvent("Restaurant prepared ingredients");
                    break;
                case "6":
                    internalEvent("Restaurant cooked order");
                    break;
                case "7":
                    internalEvent("Restaurant packed order");
                    break;
                case "8":
                    sendEvent(SystemConfig.ORDER_PROCESSOR, "Order Ready");
                    break;
                case "33":
                    initiateSnapshot();
                    break;
                case "10":
                    Colors.line(Colors.WHITE + getSnapshotReport() + Colors.END);
                    break;
                case "11":
                    printConsolidatedReport();
                    break;
                case "0":
                    Colors.line("Exiting Restaurant process.");
                    return;
                default:
                    Colors.line(Colors.RED + "Invalid choice." + Colors.END);
            }
        }
    }
}
