package com.meridian.sentinel.converter.legacy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LegacyFileLocatorTest {

    @Test
    void locatesEachSupportedSourceInAscendingDateOrder() {
        LegacyFileLocator locator = new LegacyFileLocator();
        for (LegacyFileLocator.Source source : LegacyFileLocator.Source.values()) {
            List<LegacyFileLocator.LocatedFile> files =
                    locator.locate(Path.of("data/legacy"), source, List.of());
            assertThat(files).extracting(LegacyFileLocator.LocatedFile::businessDate)
                    .containsExactly(LocalDate.parse("2026-11-02"),
                            LocalDate.parse("2026-11-03"),
                            LocalDate.parse("2026-11-04"));
        }
    }

    @Test
    void reportsARequestedMissingDay(@TempDir Path temp) throws IOException {
        Path ledgerOne = Files.createDirectories(temp.resolve("ledgerone"));
        Files.copy(
                Path.of("data/legacy/ledgerone/ledgerone_signoff_20261102.json"),
                ledgerOne.resolve("ledgerone_signoff_20261102.json"));

        assertThatThrownBy(() -> new LegacyFileLocator().locate(
                temp,
                LegacyFileLocator.Source.LEDGERONE,
                List.of(LocalDate.parse("2026-11-02"), LocalDate.parse("2026-11-03"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("LEDGERONE days")
                .hasMessageContaining("2026-11-03");
    }

    @Test
    void rejectsMissingSourceDirectoryAndCanRestrictKnownDays(@TempDir Path temp) {
        LegacyFileLocator locator = new LegacyFileLocator();
        assertThatThrownBy(() -> locator.locate(
                temp, LegacyFileLocator.Source.WATCHTOWER, List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Missing legacy source directory");

        List<LegacyFileLocator.LocatedFile> restricted = locator.locate(
                Path.of("data/legacy"),
                LegacyFileLocator.Source.LEDGERONE,
                List.of(LocalDate.parse("2026-11-03")));
        assertThat(restricted).extracting(LegacyFileLocator.LocatedFile::businessDate)
                .containsExactly(LocalDate.parse("2026-11-03"));
    }
}
