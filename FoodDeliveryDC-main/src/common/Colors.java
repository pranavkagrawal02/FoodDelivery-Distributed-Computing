package common;

import java.util.List;

/**
 * ANSI terminal formatting for demo-friendly output.
 *
 * <p>Every print goes through {@link #line(String)} / {@link #block(List)}, which hold
 * {@link #OUT_LOCK}. Without that, an event printed by a channel-delivery thread can land
 * in the middle of a menu being printed by the main thread and garble the demo.</p>
 */
public final class Colors {

    private Colors() { }

    private static final String ESC = String.valueOf((char) 27);

    public static final String HEADER = ESC + "[95m";
    public static final String BLUE   = ESC + "[94m";
    public static final String GREEN  = ESC + "[92m";
    public static final String RED    = ESC + "[91m";
    public static final String YELLOW = ESC + "[93m";
    public static final String CYAN   = ESC + "[96m";
    public static final String WHITE  = ESC + "[97m";
    public static final String BOLD   = ESC + "[1m";
    public static final String END    = ESC + "[0m";

    /** Guards multi-line console output so concurrent writers never interleave. */
    public static final Object OUT_LOCK = new Object();

    private static volatile boolean quiet = Boolean.getBoolean("fd.quiet");

    /** Silences process chatter (used by the test suite for high-volume runs). */
    public static void setQuiet(boolean value) {
        quiet = value;
    }

    public static void line(String text) {
        if (quiet) return;
        synchronized (OUT_LOCK) {
            System.out.println(text);
        }
    }

    /** Prints several lines as one uninterruptible block. */
    public static void block(List<String> lines) {
        if (quiet || lines.isEmpty()) return;
        synchronized (OUT_LOCK) {
            for (String text : lines) {
                System.out.println(text);
            }
        }
    }

    public static void rule() {
        line(CYAN + BOLD + "=".repeat(75) + END);
    }

    public static void title(String s) {
        synchronized (OUT_LOCK) {
            rule();
            line(CYAN + BOLD + SystemConfig.GROUP_LABEL + "  |  " + s + END);
            rule();
        }
    }

    /** Prints a titled menu and the trailing prompt atomically. */
    public static void menu(String titleText, String... options) {
        synchronized (OUT_LOCK) {
            title(titleText);
            if (quiet) return;
            for (String option : options) {
                System.out.println(option);
            }
            System.out.print("Choice: ");
        }
    }
}
