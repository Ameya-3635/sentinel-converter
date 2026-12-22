package com.meridian.sentinel.converter.legacy;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.BreachMandatory;
import com.meridian.sentinel.contract.model.BreachType;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.converter.mapping.LimitGuardMapper;
import com.meridian.sentinel.converter.model.LegacyEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LimitGuardParserTest {

    private final LimitGuardParser parser = new LimitGuardParser();

    @Test
    void parsesGoldenDaysAndMapsRequiredSample() {
        List<LegacyEvent> dayOne = parseDay("2026-11-02");
        List<LegacyEvent> dayTwo = parseDay("2026-11-03");
        assertThat(dayOne).hasSize(47);
        assertThat(dayTwo).hasSize(93);
        List<LegacyEvent> dayThree = parseDay("2026-11-04");
        assertThat(dayThree).hasSize(137);

        LegacyEvent sample = parseDay("2026-11-02").stream()
                .filter(event -> event.eventKey().equals("LG-CR-700112"))
                .findFirst()
                .orElseThrow();
        EnvelopeRecord mapped = new LimitGuardMapper().map(sample, Action.CREATE);
        BreachMandatory mandatory = (BreachMandatory) mapped.mandatory();
        assertThat(mandatory.breachType()).isEqualTo(BreachType.VAR);
        assertThat(mapped.common().status()).isEqualTo("OPEN");
        assertThat(mapped.common().lastModified()).hasToString("2026-11-02T08:40:38Z");
        Object contextValue = mapped.extra().get("context");
        assertThat(contextValue).isInstanceOf(Map.class);
        @SuppressWarnings("unchecked")
        List<Map<String, String>> limits =
                (List<Map<String, String>>) ((Map<String, Object>) contextValue).get("limits");
        assertThat(limits).hasSize(3);
        assertThat(limits.get(0)).containsEntry("limitName", "CREDIT-L1-89");

        for (String changedKey : List.of("LG-CR-700123", "LG-CR-700126")) {
            LegacyEvent before = find(dayOne, changedKey);
            LegacyEvent after = find(dayTwo, changedKey);
            assertThat(before.fields()).containsEntry("isTechnical", "false");
            assertThat(after.fields()).containsEntry("isTechnical", "true");
            assertThat(((BreachMandatory) new LimitGuardMapper().map(before, Action.CREATE)
                    .mandatory()).isTechnical()).isFalse();
            assertThat(((BreachMandatory) new LimitGuardMapper().map(after, Action.UPDATE)
                    .mandatory()).isTechnical()).isTrue();
        }
    }

    @Test
    void rejectsInvalidBooleanAndMissingContext(@TempDir Path temp) throws Exception {
        copyDay(temp, "20261102");
        Path rates = temp.resolve("limitguard_rates_20261102.csv");
        String original = Files.readString(rates);
        Files.writeString(rates, original.replaceFirst(",N,", ",X,"));
        assertThatThrownBy(() -> parser.parse(rates))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TECHNICAL")
                .hasMessageContaining("X");

        copyDay(temp.resolve("missing"), "20261102");
        Path missingRates = temp.resolve("missing/limitguard_rates_20261102.csv");
        Path context = temp.resolve("missing/limitguard_context_20261102.xml");
        String contextText = Files.readString(context);
        Files.writeString(context, contextText.replaceAll(
                "<breach id=\"LG-RA-700104\">.*?</breach>", ""));
        assertThatThrownBy(() -> parser.parse(missingRates, context))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing LimitGuard context")
                .hasMessageContaining("LG-RA-700104");
    }

    @Test
    void rejectsInvalidContractEnumWithEventContext() {
        LimitGuardMapper mapper = new LimitGuardMapper();
        LegacyEvent event = parser.parse(
                Path.of("data/legacy/limitguard/limitguard_rates_20261102.csv")).get(0);
        Map<String, String> fields = new java.util.HashMap<>(event.fields());
        fields.put("breachType", "INVALID");
        LegacyEvent invalid = new LegacyEvent(
                event.source(), event.workflow(), event.businessDate(), event.eventKey(),
                event.status(), event.createdAt(), event.lastModified(), fields);

        assertThatThrownBy(() -> mapper.map(invalid, Action.CREATE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("LIMITGUARD")
                .hasMessageContaining("INVALID");
    }

    @Test
    void handlesAbsentCurrencyWithoutNullPointerException() {
        LimitGuardMapper mapper = new LimitGuardMapper();
        LegacyEvent credit = parser.parse(
                Path.of("data/legacy/limitguard/limitguard_credit_20261102.csv")).get(0);
        Map<String, String> withoutCurrency = new java.util.HashMap<>(credit.fields());
        withoutCurrency.remove("currency");
        LegacyEvent malformedCredit = new LegacyEvent(
                credit.source(), credit.workflow(), credit.businessDate(), credit.eventKey(),
                credit.status(), credit.createdAt(), credit.lastModified(), withoutCurrency);

        BreachMandatory mapped = (BreachMandatory) mapper
                .map(malformedCredit, Action.CREATE).mandatory();
        assertThat(mapped.currency()).isNull();

        LegacyEvent rates = parser.parse(
                Path.of("data/legacy/limitguard/limitguard_rates_20261102.csv")).get(0);
        Map<String, String> ratesWithoutCurrency = new java.util.HashMap<>(rates.fields());
        ratesWithoutCurrency.remove("currency");
        LegacyEvent malformedRates = new LegacyEvent(
                rates.source(), rates.workflow(), rates.businessDate(), rates.eventKey(),
                rates.status(), rates.createdAt(), rates.lastModified(), ratesWithoutCurrency);

        assertThatThrownBy(() -> mapper.map(malformedRates, Action.CREATE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing currency")
                .isNotInstanceOf(NullPointerException.class);
    }

    @Test
    void rejectsLimitOutsideClosedBreach(@TempDir Path temp) throws Exception {
        Path rates = Path.of("data/legacy/limitguard/limitguard_rates_20261102.csv");
        Path malformed = temp.resolve("limitguard_context_20261102.xml");
        Files.writeString(malformed, """
                <?xml version="1.0" encoding="UTF-8"?>
                <context businessDate="2026-11-02">
                  <breach id="LG-RA-700104">
                    <limit name="RATES-L1-31" riskType="VEGA" level="TIER0" ccy="USD"/>
                  </breach>
                  <limit name="ORPHAN" riskType="VAR" level="TIER1" ccy="USD"/>
                </context>
                """);

        assertThatThrownBy(() -> parser.parse(rates, malformed))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(malformed.toString())
                .hasMessageContaining("limit outside breach");
    }

    private List<LegacyEvent> parseDay(String day) {
        return parser.parseDay(Path.of("data/legacy/limitguard"), LocalDate.parse(day));
    }

    private LegacyEvent find(List<LegacyEvent> events, String eventKey) {
        return events.stream()
                .filter(event -> event.eventKey().equals(eventKey))
                .findFirst()
                .orElseThrow();
    }

    private void copyDay(Path target, String date) throws Exception {
        Files.createDirectories(target);
        Path source = Path.of("data/legacy/limitguard");
        Files.copy(source.resolve("limitguard_rates_" + date + ".csv"),
                target.resolve("limitguard_rates_" + date + ".csv"),
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        Files.copy(source.resolve("limitguard_context_" + date + ".xml"),
                target.resolve("limitguard_context_" + date + ".xml"),
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }
}
