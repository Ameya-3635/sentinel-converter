package com.meridian.sentinel.converter.legacy;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.BusinessLine;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.contract.model.Region;
import com.meridian.sentinel.contract.model.SignMandatory;
import com.meridian.sentinel.converter.mapping.LedgerOneMapper;
import com.meridian.sentinel.converter.model.LegacyEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LedgerOneParserTest {

    private final LedgerOneParser parser = new LedgerOneParser();
    private final LedgerOneMapper mapper = new LedgerOneMapper();

    @Test
    void parsesGoldenDaysAndMapsRequiredSample() {
        List<LegacyEvent> dayOne = parse("20261102");
        List<LegacyEvent> dayTwo = parse("20261103");
        List<LegacyEvent> dayThree = parse("20261104");

        assertThat(dayOne).hasSize(19);
        assertThat(dayTwo).hasSize(36);
        assertThat(dayThree).hasSize(54);
        assertThat(dayThree).extracting(LegacyEvent::status)
                .filteredOn("PENDING"::equals).hasSize(21);
        assertThat(dayThree).extracting(LegacyEvent::status)
                .filteredOn("ESCALATED"::equals).hasSize(13);
        assertThat(dayThree).extracting(LegacyEvent::status)
                .filteredOn("SIGNED"::equals).hasSize(20);

        LegacyEvent sample = dayOne.stream()
                .filter(event -> event.eventKey().equals("LO-G1895-20261102"))
                .findFirst()
                .orElseThrow();
        EnvelopeRecord mapped = mapper.map(sample, Action.CREATE);
        SignMandatory mandatory = (SignMandatory) mapped.mandatory();
        assertThat(mapped.common().status()).isEqualTo("ESCALATED");
        assertThat(mandatory.ownerUid()).isEqualTo("u21949");
        assertThat(mandatory.businessLine()).isEqualTo(BusinessLine.RATES);
        assertThat(mandatory.region()).isEqualTo(Region.EMEA);
        assertThat(mapped.extra()).isEmpty();
    }

    @Test
    void rejectsMissingStateAndNamesFileAndRow(@TempDir Path temp) throws Exception {
        Path invalid = temp.resolve("ledgerone_signoff_20261102.json");
        Files.writeString(invalid,
                "{\"reportDate\":\"2026-11-02\",\"groups\":[{" +
                        "\"workflowInstanceKey\":\"LO-X\",\"signOffGroup\":\"G1\"," +
                        "\"globalBusinessLine\":\"RATES\",\"signOffUser\":{\"uid\":\"u12345\",\"name\":\"A\"}," +
                        "\"region\":\"EMEA\",\"lastUpdate\":\"2026-11-02T00:00:00Z\",\"comment\":\"\"}]}");

        assertThatThrownBy(() -> parser.parse(invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(invalid.toString())
                .hasMessageContaining("row 1 LO-X")
                .hasMessageContaining("state is required");
    }

    @Test
    void rejectsWrongReportDate(@TempDir Path temp) throws Exception {
        Path invalid = temp.resolve("ledgerone_signoff_20261102.json");
        Files.writeString(invalid,
                "{\"reportDate\":\"2026-11-03\",\"groups\":[]}");

        assertThatThrownBy(() -> parser.parse(invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not match file date");
    }

    @Test
    void rejectsInvalidContractEnumWithEventContext(@TempDir Path temp) throws Exception {
        Path invalid = temp.resolve("ledgerone_signoff_20261102.json");
        Files.writeString(invalid,
                "{\"reportDate\":\"2026-11-02\",\"groups\":[{" +
                        "\"workflowInstanceKey\":\"LO-X\",\"signOffGroup\":\"G1\"," +
                        "\"globalBusinessLine\":\"RATES\",\"signOffUser\":{\"uid\":\"u12345\",\"name\":\"A\"}," +
                        "\"region\":\"BAD\",\"state\":\"PENDING\",\"lastUpdate\":\"2026-11-02T00:00:00Z\"," +
                        "\"comment\":\"\"}]}");

        LegacyEvent event = parser.parse(invalid).get(0);
        assertThatThrownBy(() -> mapper.map(event, Action.CREATE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("LEDGERONE LO-X")
                .hasMessageContaining("BAD");
    }

    private List<LegacyEvent> parse(String day) {
        return parser.parse(Path.of("data/legacy/ledgerone/ledgerone_signoff_" + day + ".json"));
    }
}
