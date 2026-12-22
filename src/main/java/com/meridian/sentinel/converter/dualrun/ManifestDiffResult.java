package com.meridian.sentinel.converter.dualrun;

public record ManifestDiffResult(
        int expected,
        int actual,
        long missing,
        long unexpected,
        long mismatched) {

    public boolean matches() {
        return missing == 0 && unexpected == 0 && mismatched == 0;
    }

    public String resultLine() {
        return expected + " expected, " + actual + " actual, "
                + missing + " missing, " + unexpected + " unexpected";
    }
}
