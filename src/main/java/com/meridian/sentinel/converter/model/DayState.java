package com.meridian.sentinel.converter.model;

import java.time.LocalDate;
import java.util.List;
import java.util.Objects;

public record DayState(LocalDate businessDate, List<LegacyEvent> events) {

    public DayState {
        Objects.requireNonNull(businessDate, "businessDate");
        events = List.copyOf(events);
    }
}
