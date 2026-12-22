package com.meridian.sentinel.converter.legacy;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.AlertMandatory;
import com.meridian.sentinel.contract.model.AlertType;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.converter.mapping.WatchTowerMapper;
import com.meridian.sentinel.converter.model.LegacyEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WatchTowerParserTest {

    private final WatchTowerParser parser = new WatchTowerParser();

    @Test
    void parsesGoldenDaysAndPreservesSubjectOrder() {
        assertThat(parse("20261102")).hasSize(25);
        assertThat(parse("20261103")).hasSize(50);
        List<LegacyEvent> dayThree = parse("20261104");
        assertThat(dayThree).hasSize(75);

        LegacyEvent sample = parse("20261102").stream()
                .filter(event -> event.eventKey().equals("WT-300102"))
                .findFirst()
                .orElseThrow();
        EnvelopeRecord mapped = new WatchTowerMapper().map(sample, Action.CREATE);
        AlertMandatory mandatory = (AlertMandatory) mapped.mandatory();
        assertThat(mandatory.alertType()).isEqualTo(AlertType.COMMS);
        assertThat(mandatory.subjectIds()).containsExactly("u13724", "u96667", "u54097");
        assertThat(mapped.extra()).containsEntry("channel", "CHAT");
    }

    @Test
    void rejectsDtdAndExternalEntityWithoutReadingEntity(@TempDir Path temp) throws Exception {
        Path invalid = temp.resolve("watchtower_alerts_20261102.xml");
        Files.writeString(invalid, """
                <?xml version="1.0"?>
                <!DOCTYPE alerts [<!ENTITY secret SYSTEM "file:///this-must-not-be-read">]>
                <alerts businessDate="2026-11-02">
                  <alert id="WT-X"><comment>&secret;</comment></alert>
                </alerts>
                """);

        assertThatThrownBy(() -> parser.parse(invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("DTD declarations are not allowed");
    }

    @Test
    void rejectsMissingRequiredAlertDataAndInvalidContractEnum(@TempDir Path temp) throws Exception {
        Path invalid = temp.resolve("watchtower_alerts_20261102.xml");
        Files.writeString(invalid, """
                <alerts businessDate="2026-11-02">
                  <alert id="WT-X">
                    <type>COMMS</type><subjects/><escalatedTo>LEGAL</escalatedTo>
                    <reviewer uid="u12345"/><policy>POL-101</policy><status>OPEN</status>
                    <raisedOn>2026-11-02T00:00:00Z</raisedOn>
                    <lastModified>2026-11-02T00:00:00Z</lastModified><channel>CHAT</channel>
                  </alert>
                </alerts>
                """);

        assertThatThrownBy(() -> parser.parse(invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("WT-X")
                .hasMessageContaining("at least one subject");

        LegacyEvent event = parse("20261102").get(0);
        LegacyEvent invalidEnum = new LegacyEvent(
                event.source(), event.workflow(), event.businessDate(), event.eventKey(),
                event.status(), event.createdAt(), event.lastModified(),
                java.util.Map.of(
                        "alertType", "INVALID",
                        "subjectIds", "u12345",
                        "escalatedTo", "LEGAL",
                        "reviewerUid", "u12345",
                        "policyCode", "POL-101",
                        "channel", "CHAT",
                        "comment", ""));
        assertThatThrownBy(() -> new WatchTowerMapper().map(invalidEnum, Action.CREATE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(event.eventKey())
                .hasMessageContaining("INVALID");
    }

    private List<LegacyEvent> parse(String day) {
        return parser.parse(Path.of("data/legacy/watchtower/watchtower_alerts_" + day + ".xml"));
    }
}
