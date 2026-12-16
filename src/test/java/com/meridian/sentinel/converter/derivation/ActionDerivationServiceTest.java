package com.meridian.sentinel.converter.derivation;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.contract.model.WorkflowCode;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.legacy.LedgerOneParser;
import com.meridian.sentinel.converter.legacy.LimitGuardParser;
import com.meridian.sentinel.converter.legacy.TradeFixParser;
import com.meridian.sentinel.converter.legacy.WatchTowerParser;
import com.meridian.sentinel.converter.model.DayState;
import com.meridian.sentinel.converter.model.LegacyEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ActionDerivationServiceTest {

    private static final List<LocalDate> DAYS = List.of(
            LocalDate.parse("2026-11-02"),
            LocalDate.parse("2026-11-03"),
            LocalDate.parse("2026-11-04"));

    @Test
    void derivesGoldenActionCountsAndFinalState() throws Exception {
        ActionDerivationService service = new ActionDerivationService(new ConverterProperties());
        List<DerivedEvent> actions = deriveGolden(service, event -> event);

        assertThat(actions).hasSize(1_121);
        assertCounts(actions, SourceSystem.LEDGERONE, List.of(19, 17, 18), List.of(6, 8, 23));
        assertCounts(actions, SourceSystem.TRADEFIX, List.of(127, 127, 126),
                List.of(42, 81, 159));
        assertCounts(actions, SourceSystem.WATCHTOWER, List.of(25, 25, 25),
                List.of(8, 16, 29));
        assertCounts(actions, SourceSystem.LIMITGUARD, List.of(47, 46, 44),
                List.of(18, 32, 53));
        assertThat(actions).filteredOn(action -> action.phase() == 1).hasSize(646);
        assertThat(actions).filteredOn(action -> action.phase() == 2).hasSize(475);

        Map<String, ExpectedState> expected = expectedStates(
                Path.of("data/expected/expected_final_state_initial.csv"));
        Set<String> knownDifferences = expectedKeys(
                Path.of("data/expected/expected_dual_run_differences.csv"));
        Map<String, DerivedFinalState> actual = service.finalStates().stream()
                .collect(Collectors.toMap(DerivedFinalState::eventKey, state -> state));

        assertThat(actual).hasSize(646);
        assertThat(actual.keySet()).containsAll(knownDifferences);
        List<String> mismatches = expected.entrySet().stream()
                .filter(entry -> {
                    DerivedFinalState state = actual.get(entry.getKey());
                    return state == null || !entry.getValue().matches(state);
                })
                .map(Map.Entry::getKey)
                .toList();
        assertThat(mismatches).isEmpty();
        assertThat(actual.keySet()).doesNotContain("TF-45991804 ");
        assertThat(actual).containsKey("TF-45991804");
        assertThat(actual.get("TF-45991804").status()).isEqualTo("OPEN");
        assertThat(knownDifferences).hasSize(27);
        assertThat(actual.keySet()).containsAll(expected.keySet());
    }

    @Test
    void changedStatusProducesExactlyOneFinalStateMismatch(@TempDir Path temp) throws Exception {
        ActionDerivationService service = new ActionDerivationService(new ConverterProperties());
        deriveGolden(service, event -> event.eventKey().equals("TF-45990004")
                && event.businessDate().equals(LocalDate.parse("2026-11-04"))
                ? copy(event, "UNDER_REVIEW", event.lastModified())
                : event);

        Map<String, DerivedFinalState> actual = service.finalStates().stream()
                .collect(Collectors.toMap(DerivedFinalState::eventKey, state -> state));
        Map<String, ExpectedState> expected = expectedStates(
                Path.of("data/expected/expected_final_state_initial.csv"));
        List<String> mismatches = expected.entrySet().stream()
                .filter(entry -> {
                    DerivedFinalState state = actual.get(entry.getKey());
                    return state == null || !entry.getValue().matches(state);
                })
                .map(Map.Entry::getKey)
                .toList();
        assertThat(mismatches).containsExactly("TF-45990004");

        new DerivedFinalStateWriter().write(temp.resolve("derived.csv"), service.finalStates());
        List<String> lines = Files.readAllLines(temp.resolve("derived.csv"));
        assertThat(lines).hasSize(647);
        assertThat(lines.get(0)).isEqualTo(
                "eventKey,workflowCode,status,closed,versions,lastModified");
        assertThat(lines.stream().skip(1).map(line -> line.substring(0, line.indexOf(','))))
                .isSorted();
    }

    @Test
    void separatesCreateFromLaterActionAndOrdersSyntheticTimestamp() {
        ActionDerivationService service = new ActionDerivationService(new ConverterProperties());
        OffsetDateTime timestamp = OffsetDateTime.parse("2026-11-02T08:00:00Z");
        LegacyEvent event = event(
                "TF-X", WorkflowCode.TRADE_AMEND, "JUSTIFIED", timestamp, timestamp);

        List<DerivedEvent> derived = service.derive(new DayState(
                LocalDate.parse("2026-11-02"), List.of(event)));

        assertThat(derived).hasSize(2);
        assertThat(derived.get(0).phase()).isEqualTo(1);
        assertThat(derived.get(0).action()).isEqualTo(Action.CREATE);
        assertThat(derived.get(0).event().status()).isEqualTo("OPEN");
        assertThat(derived.get(0).event().lastModified())
                .isEqualTo(timestamp.minusSeconds(1));
        assertThat(derived.get(1).phase()).isEqualTo(2);
        assertThat(derived.get(1).action()).isEqualTo(Action.CLOSE);
        assertThat(derived.get(1).event().lastModified()).isEqualTo(timestamp);
        assertThat(derived.get(0).phase()).isNotEqualTo(derived.get(1).phase());
    }

    @Test
    void failsOrSkipsTimestampRegressionAccordingToConfiguration() {
        OffsetDateTime first = OffsetDateTime.parse("2026-11-02T10:00:00Z");
        LegacyEvent initial = event(
                "TF-X", WorkflowCode.TRADE_AMEND, "OPEN", first, first);
        LegacyEvent regression = copy(initial, "UNDER_REVIEW", first.minusSeconds(1));
        DayState day = new DayState(LocalDate.parse("2026-11-02"), List.of(initial));
        DayState regressedDay = new DayState(
                LocalDate.parse("2026-11-03"), List.of(new LegacyEvent(
                        regression.source(), regression.workflow(),
                        LocalDate.parse("2026-11-03"), regression.eventKey(),
                        regression.status(), regression.createdAt(),
                        regression.lastModified(), regression.fields())));

        ActionDerivationService failing = new ActionDerivationService(new ConverterProperties());
        failing.derive(day);
        assertThatThrownBy(() -> failing.derive(regressedDay))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("TF-X")
                .hasMessageContaining("regressed");

        ConverterProperties properties = new ConverterProperties();
        properties.setOnRegression(ConverterProperties.OnRegression.SKIP);
        ActionDerivationService skipping = new ActionDerivationService(properties);
        skipping.derive(day);
        assertThat(skipping.derive(regressedDay)).isEmpty();
        assertThat(skipping.finalStates()).singleElement()
                .satisfies(state -> assertThat(state.lastModified()).isEqualTo(first));
    }

    @Test
    void rejectsOutOfOrderBusinessDays() {
        ActionDerivationService service = new ActionDerivationService(new ConverterProperties());
        OffsetDateTime timestamp = OffsetDateTime.parse("2026-11-03T08:00:00Z");
        LegacyEvent event = new LegacyEvent(
                SourceSystem.TRADEFIX,
                WorkflowCode.TRADE_AMEND,
                LocalDate.parse("2026-11-03"),
                "TF-ORDER",
                "OPEN",
                timestamp,
                timestamp,
                Map.of());
        service.derive(new DayState(
                LocalDate.parse("2026-11-03"), List.of(event)));

        LegacyEvent earlier = new LegacyEvent(
                event.source(), event.workflow(),
                LocalDate.parse("2026-11-02"), event.eventKey(),
                event.status(), event.createdAt(), event.lastModified(), event.fields());
        assertThatThrownBy(() -> service.derive(new DayState(
                LocalDate.parse("2026-11-02"), List.of(earlier))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("out of order")
                .hasMessageContaining("2026-11-02")
                .hasMessageContaining("2026-11-03");
    }

    @Test
    void serializesConcurrentDayDerivationWithoutLosingState() throws Exception {
        ActionDerivationService service = new ActionDerivationService(new ConverterProperties());
        LegacyEvent event = event(
                "TF-CONCURRENT",
                WorkflowCode.TRADE_AMEND,
                "OPEN",
                OffsetDateTime.parse("2026-11-02T08:00:00Z"),
                OffsetDateTime.parse("2026-11-02T08:00:00Z"));
        var executor = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<java.util.concurrent.Future<List<DerivedEvent>>> futures =
                    java.util.stream.IntStream.range(0, 100)
                            .mapToObj(index -> executor.submit(() -> {
                                start.await();
                                return service.derive(new DayState(
                                        LocalDate.parse("2026-11-02"), List.of(event)));
                            }))
                            .toList();
            start.countDown();
            int createCount = 0;
            for (var future : futures) {
                List<DerivedEvent> derived = future.get();
                if (!derived.isEmpty()) {
                    assertThat(derived).singleElement()
                            .satisfies(action -> assertThat(action.action())
                                    .isEqualTo(Action.CREATE));
                    createCount++;
                }
            }
            assertThat(createCount).isOne();
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(service.finalStates()).singleElement()
                .satisfies(state -> assertThat(state.eventKey()).isEqualTo("TF-CONCURRENT"));
    }

    private List<DerivedEvent> deriveGolden(
            ActionDerivationService service, Function<LegacyEvent, LegacyEvent> transform)
            throws Exception {
        List<DerivedEvent> result = new ArrayList<>();
        Map<LocalDate, Map<SourceSystem, List<LegacyEvent>>> byDay = loadGolden();
        for (LocalDate day : DAYS) {
            List<LegacyEvent> events = byDay.get(day).values().stream()
                    .flatMap(List::stream)
                    .map(transform)
                    .toList();
            result.addAll(service.derive(new DayState(day, events)));
        }
        return result;
    }

    private Map<LocalDate, Map<SourceSystem, List<LegacyEvent>>> loadGolden() {
        Map<LocalDate, Map<SourceSystem, List<LegacyEvent>>> result = new LinkedHashMap<>();
        LedgerOneParser ledgerOne = new LedgerOneParser();
        TradeFixParser tradeFix = new TradeFixParser();
        WatchTowerParser watchTower = new WatchTowerParser();
        LimitGuardParser limitGuard = new LimitGuardParser();
        for (LocalDate day : DAYS) {
            String basicDate = day.toString().replace("-", "");
            Map<SourceSystem, List<LegacyEvent>> sources = new LinkedHashMap<>();
            sources.put(SourceSystem.LEDGERONE, ledgerOne.parse(Path.of(
                    "data/legacy/ledgerone/ledgerone_signoff_" + basicDate + ".json")));
            sources.put(SourceSystem.TRADEFIX, tradeFix.parse(Path.of(
                    "data/legacy/tradefix/TRADEFIX_EVENTS_" + basicDate + ".csv")));
            sources.put(SourceSystem.WATCHTOWER, watchTower.parse(Path.of(
                    "data/legacy/watchtower/watchtower_alerts_" + basicDate + ".xml")));
            sources.put(SourceSystem.LIMITGUARD,
                    limitGuard.parseDay(Path.of("data/legacy/limitguard"), day));
            result.put(day, sources);
        }
        return result;
    }

    private void assertCounts(List<DerivedEvent> actions, SourceSystem source,
                              List<Integer> phaseOne, List<Integer> phaseTwo) {
        for (int index = 0; index < DAYS.size(); index++) {
            LocalDate day = DAYS.get(index);
            long creates = actions.stream()
                    .filter(action -> action.phase() == 1)
                    .filter(action -> action.event().source() == source)
                    .filter(action -> action.event().businessDate().equals(day))
                    .count();
            long later = actions.stream()
                    .filter(action -> action.phase() == 2)
                    .filter(action -> action.event().source() == source)
                    .filter(action -> action.event().businessDate().equals(day))
                    .count();
            assertThat(creates).as("%s %s phase 1", source, day)
                    .isEqualTo(phaseOne.get(index).longValue());
            assertThat(later).as("%s %s phase 2", source, day)
                    .isEqualTo(phaseTwo.get(index).longValue());
        }
    }

    private Map<String, ExpectedState> expectedStates(Path path) throws Exception {
        List<String> lines = Files.readAllLines(path);
        Map<String, ExpectedState> expected = new LinkedHashMap<>();
        for (String line : lines.subList(1, lines.size())) {
            String[] fields = line.split(",", -1);
            expected.put(fields[0], new ExpectedState(
                    WorkflowCode.valueOf(fields[1]),
                    fields[2],
                    Boolean.parseBoolean(fields[3]),
                    Integer.parseInt(fields[4]),
                    OffsetDateTime.parse(fields[5])));
        }
        return expected;
    }

    private Set<String> expectedKeys(Path path) throws Exception {
        return Files.readAllLines(path).stream()
                .skip(1)
                .map(line -> line.substring(0, line.indexOf(',')))
                .collect(Collectors.toSet());
    }

    private LegacyEvent event(String key, WorkflowCode workflow, String status,
                              OffsetDateTime createdAt, OffsetDateTime lastModified) {
        return new LegacyEvent(
                SourceSystem.TRADEFIX,
                workflow,
                LocalDate.parse("2026-11-02"),
                key,
                status,
                createdAt,
                lastModified,
                Map.of());
    }

    private LegacyEvent copy(LegacyEvent event, String status, OffsetDateTime lastModified) {
        return new LegacyEvent(
                event.source(), event.workflow(), event.businessDate(), event.eventKey(),
                status, event.createdAt(), lastModified, event.fields());
    }

    private record ExpectedState(
            WorkflowCode workflowCode,
            String status,
            boolean closed,
            int versions,
            OffsetDateTime lastModified) {

        private boolean matches(DerivedFinalState actual) {
            return workflowCode == actual.workflowCode()
                    && status.equals(actual.status())
                    && closed == actual.closed()
                    && lastModified.equals(actual.lastModified());
        }
    }
}
