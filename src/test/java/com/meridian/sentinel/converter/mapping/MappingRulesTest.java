package com.meridian.sentinel.converter.mapping;

import com.meridian.sentinel.contract.model.WorkflowCode;
import com.meridian.sentinel.converter.config.ConverterProperties;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MappingRulesTest {

    @Test
    void appliesConfiguredStatusRulesWithoutChangingCallerValues() {
        ConverterProperties properties = new ConverterProperties();
        StatusRules rules = new StatusRules(properties);

        assertThat(rules.initialStatus(WorkflowCode.PNL_SIGNOFF)).isEqualTo("PENDING");
        assertThat(rules.initialStatus(WorkflowCode.COMMS_ALERT)).isEqualTo("OPEN");
        assertThat(rules.normalize(" signed ")).isEqualTo("SIGNED");
        assertThat(rules.isClosing("signed")).isTrue();
        assertThat(rules.isClosing("open")).isFalse();
    }

    @Test
    void rejectsMissingStatusConfigurationAndBlankStatus() {
        ConverterProperties properties = new ConverterProperties();
        properties.getInitialStatus().remove("default");
        StatusRules rules = new StatusRules(properties);

        assertThatThrownBy(() -> rules.initialStatus(WorkflowCode.COMMS_ALERT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("COMMS_ALERT");
        assertThatThrownBy(() -> rules.normalize(" "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("status is required");
    }

    @Test
    void parsesUtcAndOnlyConfiguredZoneLessTimestamps() {
        assertThat(Timestamps.parseStrictUtc("2026-11-02T08:40:38Z", "sample"))
                .isEqualTo(OffsetDateTime.of(2026, 11, 2, 8, 40, 38, 0, ZoneOffset.UTC));
        assertThat(Timestamps.parseAssumedZone(
                "2026-11-02 08:40:38",
                ZoneOffset.UTC,
                "credit"))
                .isEqualTo(OffsetDateTime.of(2026, 11, 2, 8, 40, 38, 0, ZoneOffset.UTC));
    }

    @Test
    void rejectsInvalidTimestampsForUnconfiguredLayouts() {
        assertThatThrownBy(() -> Timestamps.parseStrictUtc("2026-11-02 08:40:38", "sample"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sample");
        assertThatThrownBy(() -> Timestamps.parseStrictUtc("2026-13-40T00:00:00Z", "sample"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid ISO-8601");
        assertThatThrownBy(() -> Timestamps.parseStrictUtc(null, "sample"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("required");
        assertThatThrownBy(() -> Timestamps.parseStrictUtc("2026-11-02T08:40:38+01:00", "sample"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing Z");
        assertThatThrownBy(() -> Timestamps.parseAssumedZone(
                "2026-13-40 00:00:00", ZoneOffset.UTC, "credit"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid zone-less");
        assertThatThrownBy(() -> Timestamps.parseAssumedZone("", ZoneOffset.UTC, "credit"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("required");
    }
}
