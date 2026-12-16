package com.meridian.sentinel.converter.derivation;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.mapping.StatusRules;
import com.meridian.sentinel.converter.model.DayState;
import com.meridian.sentinel.converter.model.LegacyEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.OffsetDateTime;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

public final class ActionDerivationService {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(ActionDerivationService.class);
    private final StatusRules statusRules;
    private final ConverterProperties.OnRegression onRegression;
    private final Map<String, DerivedFinalState> carriedState = new HashMap<>();
    private LocalDate lastBusinessDate;

    public ActionDerivationService(ConverterProperties properties) {
        Objects.requireNonNull(properties, "properties");
        this.statusRules = new StatusRules(properties);
        this.onRegression = properties.getOnRegression();
    }

    /**
     * Derives one day as an atomic state transition. Calls may come from multiple threads,
     * but callers are responsible for submitting business days in chronological order.
     */
    public synchronized List<DerivedEvent> derive(DayState day) {
        Objects.requireNonNull(day, "day");
        if (lastBusinessDate != null
                && day.businessDate().isBefore(lastBusinessDate)) {
            throw new IllegalArgumentException(
                    "Business day " + day.businessDate()
                            + " is out of order after " + lastBusinessDate);
        }
        Set<String> previouslyKnown = Set.copyOf(carriedState.keySet());
        Set<String> currentKeys = day.events().stream()
                .map(LegacyEvent::eventKey)
                .collect(Collectors.toSet());
        List<DerivedEvent> derived = new ArrayList<>();
        for (LegacyEvent event : day.events()) {
            if (!event.businessDate().equals(day.businessDate())) {
                throw new IllegalArgumentException("Event " + event.eventKey()
                        + " has business date " + event.businessDate()
                        + ", expected " + day.businessDate());
            }
            DerivedFinalState carried = carriedState.get(event.eventKey());
            if (carried == null) {
                deriveNew(event, derived);
                continue;
            }
            if (event.lastModified().isBefore(carried.lastModified())) {
                handleRegression(event, carried);
                continue;
            }
            if (event.status().equals(carried.status())
                    && event.lastModified().equals(carried.lastModified())) {
                continue;
            }
            Action action = statusRules.isClosing(event.status()) ? Action.CLOSE : Action.UPDATE;
            derived.add(new DerivedEvent(2, action, event));
            carriedState.put(event.eventKey(), new DerivedFinalState(
                    event.eventKey(),
                    event.workflow(),
                    event.status(),
                    action == Action.CLOSE,
                    carried.versions() + 1,
                    event.lastModified()));
        }
        for (String missing : previouslyKnown) {
            if (!currentKeys.contains(missing)) {
                LOGGER.warn("Known event {} is absent from day {}; retaining carried state",
                        missing, day.businessDate());
            }
        }
        lastBusinessDate = day.businessDate();
        return List.copyOf(derived);
    }

    public synchronized List<DerivedFinalState> finalStates() {
        return carriedState.values().stream()
                .sorted(Comparator.comparing(DerivedFinalState::eventKey))
                .toList();
    }

    public synchronized void clear() {
        carriedState.clear();
        lastBusinessDate = null;
    }

    private void deriveNew(LegacyEvent event, List<DerivedEvent> derived) {
        String initialStatus = statusRules.initialStatus(event.workflow());
        if (event.status().equals(initialStatus)) {
            derived.add(new DerivedEvent(1, Action.CREATE, event));
            carriedState.put(event.eventKey(), state(event, 1));
            return;
        }

        OffsetDateTime createdAt = event.createdAt() != null
                ? event.createdAt()
                : event.businessDate().atStartOfDay(ZoneOffset.UTC).toOffsetDateTime();
        if (!createdAt.isBefore(event.lastModified())) {
            createdAt = event.lastModified().minusSeconds(1);
        }
        LegacyEvent syntheticCreate = new LegacyEvent(
                event.source(),
                event.workflow(),
                event.businessDate(),
                event.eventKey(),
                initialStatus,
                createdAt,
                createdAt,
                event.fields());
        Action laterAction =
                statusRules.isClosing(event.status()) ? Action.CLOSE : Action.UPDATE;
        derived.add(new DerivedEvent(1, Action.CREATE, syntheticCreate));
        derived.add(new DerivedEvent(2, laterAction, event));
        carriedState.put(event.eventKey(), new DerivedFinalState(
                event.eventKey(),
                event.workflow(),
                event.status(),
                laterAction == Action.CLOSE,
                2,
                event.lastModified()));
    }

    private DerivedFinalState state(LegacyEvent event, int versions) {
        return new DerivedFinalState(
                event.eventKey(),
                event.workflow(),
                event.status(),
                statusRules.isClosing(event.status()),
                versions,
                event.lastModified());
    }

    private void handleRegression(LegacyEvent event, DerivedFinalState carried) {
        if (onRegression == ConverterProperties.OnRegression.FAIL) {
            throw new IllegalStateException("Event " + event.eventKey()
                    + " regressed from " + carried.lastModified()
                    + " to " + event.lastModified());
        }
        LOGGER.warn("Skipping regressed event {}: carried lastModified {}, source lastModified {}",
                event.eventKey(), carried.lastModified(), event.lastModified());
    }
}
