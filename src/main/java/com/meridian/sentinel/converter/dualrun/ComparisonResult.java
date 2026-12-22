package com.meridian.sentinel.converter.dualrun;

import java.util.List;

public record ComparisonResult(List<DifferenceRow> differences) {

    public ComparisonResult {
        differences = List.copyOf(differences);
    }
}
