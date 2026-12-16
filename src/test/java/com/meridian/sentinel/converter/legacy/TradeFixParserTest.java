package com.meridian.sentinel.converter.legacy;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.ControlType;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.contract.model.SignMandatory;
import com.meridian.sentinel.converter.mapping.TradeFixMapper;
import com.meridian.sentinel.converter.model.LegacyEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TradeFixParserTest {

    private final TradeFixParser parser = new TradeFixParser();

    @Test
    void parsesGoldenDaysAndMapsRequiredSample() {
        assertThat(parse("20261102")).hasSize(127);
        assertThat(parse("20261103")).hasSize(254);
        List<LegacyEvent> dayThree = parse("20261104");
        assertThat(dayThree).hasSize(380);

        LegacyEvent sample = parse("20261102").stream()
                .filter(event -> event.eventKey().equals("TF-45990004"))
                .findFirst()
                .orElseThrow();
        EnvelopeRecord mapped = new TradeFixMapper().map(sample, Action.CREATE);
        SignMandatory mandatory = (SignMandatory) mapped.mandatory();
        assertThat(mapped.common().status()).isEqualTo("JUSTIFIED");
        assertThat(mandatory.notionalEur()).hasToString("3896701.78");
        assertThat(mandatory.controlType()).isEqualTo(ControlType.AMEND);
        assertThat(mapped.extra())
                .containsEntry("tradeRef", "1185725574/3")
                .containsEntry("hodName", "Amara Kowalski");
    }

    @Test
    void rejectsFileWithoutUtf16LeBom(@TempDir Path temp) throws Exception {
        Path invalid = temp.resolve("TRADEFIX_EVENTS_20261102.csv");
        Files.writeString(invalid, "EVENT_ID\n", StandardCharsets.UTF_16LE);

        assertThatThrownBy(() -> parser.parse(invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BOM");
    }

    @Test
    void rejectsWrongHeaderAndMalformedNotional(@TempDir Path temp) throws Exception {
        Path source = Path.of("data/legacy/tradefix/TRADEFIX_EVENTS_20261102.csv");
        String text = Files.readString(source, StandardCharsets.UTF_16);
        String[] lines = text.split("\\R", -1);

        Path wrongHeader = temp.resolve(source.getFileName().toString());
        writeUtf16Le(wrongHeader, lines[0].replace(";COMMENT", "") + "\n" + lines[1]);
        assertThatThrownBy(() -> parser.parse(wrongHeader))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unexpected header");

        for (String invalidValue : List.of("1.234,5", "12,5")) {
            Path invalid = temp.resolve("TRADEFIX_EVENTS_20261102.csv");
            writeUtf16Le(invalid, text.replace("3896701,78", invalidValue));
            assertThatThrownBy(() -> parser.parse(invalid))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("NOTIONAL_EUR")
                    .hasMessageContaining("row 2");
        }
    }

    private List<LegacyEvent> parse(String day) {
        return parser.parse(Path.of("data/legacy/tradefix/TRADEFIX_EVENTS_" + day + ".csv"));
    }

    private void writeUtf16Le(Path path, String text) throws Exception {
        byte[] content = text.getBytes(StandardCharsets.UTF_16LE);
        byte[] bytes = new byte[content.length + 2];
        bytes[0] = (byte) 0xFF;
        bytes[1] = (byte) 0xFE;
        System.arraycopy(content, 0, bytes, 2, content.length);
        Files.write(path, bytes);
    }
}
