package com.meridian.sentinel.converter.derivation;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.converter.model.LegacyEvent;

import java.util.Objects;

public record DerivedEvent(int phase, Action action, LegacyEvent event) {

    public DerivedEvent {
        if (phase < 1 || phase > 2) {
            throw new IllegalArgumentException("phase must be 1 or 2");
        }
        Objects.requireNonNull(action, "action");
        Objects.requireNonNull(event, "event");
    }
}
