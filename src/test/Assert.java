package test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Minimal zero-dependency assertion helper, so the suite runs with plain javac/java. */
public final class Assert {

    private Assert() { }

    private static int checks;
    private static final List<String> FAILURES = new ArrayList<>();
    private static String section = "";

    public static void section(String name) {
        section = name;
    }

    public static void isTrue(String what, boolean condition) {
        record(what, condition, "expected true");
    }

    public static void isFalse(String what, boolean condition) {
        record(what, !condition, "expected false");
    }

    public static void eq(String what, Object expected, Object actual) {
        record(what, java.util.Objects.equals(expected, actual),
                "expected <" + expected + "> but was <" + actual + ">");
    }

    public static void arrayEq(String what, int[] expected, int[] actual) {
        record(what, Arrays.equals(expected, actual),
                "expected " + Arrays.toString(expected) + " but was " + Arrays.toString(actual));
    }

    public static void contains(String what, String haystack, String needle) {
        record(what, haystack != null && haystack.contains(needle),
                "expected to contain <" + needle + "> in:\n" + haystack);
    }

    public static void throwsIllegalArgument(String what, Runnable body) {
        try {
            body.run();
            record(what, false, "expected IllegalArgumentException, nothing was thrown");
        } catch (IllegalArgumentException expected) {
            record(what, true, "");
        } catch (RuntimeException other) {
            record(what, false, "expected IllegalArgumentException but got " + other);
        }
    }

    private static void record(String what, boolean ok, String detail) {
        checks++;
        if (ok) {
            System.out.println("   PASS  " + what);
        } else {
            String message = section + " :: " + what + "  ->  " + detail;
            FAILURES.add(message);
            System.out.println("   FAIL  " + what + "  ->  " + detail);
        }
    }

    public static int checks() {
        return checks;
    }

    public static List<String> failures() {
        return FAILURES;
    }
}
