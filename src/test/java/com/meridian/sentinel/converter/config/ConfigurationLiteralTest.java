package com.meridian.sentinel.converter.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class ConfigurationLiteralTest {

    private static final Pattern OPERATIONAL_NUMBER =
            Pattern.compile("(?<![\\w-])(?:[1-9]\\d{3,4}|[1-9]\\d?_[0-9]{3})(?![\\w-])");
    private static final Pattern OPERATIONAL_SETTING = Pattern.compile(
            "(?i)\\b[\\w$]*(?:port|host|bootstrapServers|timeout|pollInterval|batchSize)[\\w$]*"
                    + "\\s*=\\s*(?:\"[^\"]*\"|'[^']*'|[0-9][0-9_]*)");
    private static final Pattern HOST_LITERAL = Pattern.compile(
            "(?i)(?:localhost|127\\.0\\.0\\.1)(?::\\d+)?");
    private static final Set<String> ALLOWED_CONFIGURATION_DEFAULTS = Set.of(
            "private int batchSize = 50;",
            "private String bootstrapServers = \"127.0.0.1:9092\";",
            "private long sendTimeoutMs = 10_000;",
            "private long pollIntervalMs = 1_000;",
            "private long timeoutS = 120;");

    @Test
    void mainSourcesUseConfigurationInsteadOfOperationalLiterals() throws IOException {
        assertThat(findOperationalLiterals(Path.of("src/main/java")))
                .as("hard-coded ports, hosts, timeouts, or batch sizes")
                .isEmpty();
    }

    @Test
    void detectsHardCodedPortOutsideConfigurationDefaults(
            @TempDir Path temp) throws IOException {
        Path mainSource = temp.resolve("src/main/java");
        Path probe = mainSource.resolve("com/example/UnexpectedBroker.java");
        Files.createDirectories(probe.getParent());
        Files.writeString(
                probe,
                "class UnexpectedBroker { int brokerPort = 9092; }\n",
                StandardCharsets.UTF_8);

        List<String> findings = findOperationalLiterals(mainSource);
        assertThat(findings).hasSize(1);
        assertThat(findings.get(0)).contains("9092");
    }

    private List<String> findOperationalLiterals(Path mainSource) throws IOException {
        List<String> findings = new ArrayList<>();
        try (Stream<Path> paths = Files.walk(mainSource)) {
            for (Path source : paths.filter(path -> path.toString().endsWith(".java")).toList()) {
                List<String> lines = Files.readAllLines(source, StandardCharsets.UTF_8);
                for (int index = 0; index < lines.size(); index++) {
                    String line = lines.get(index).trim();
                    if (isOperationalLiteral(line)
                            && !isAllowedConfigurationDefault(mainSource, source, line)) {
                        findings.add(mainSource.relativize(source)
                                + ":" + (index + 1) + ": " + line);
                    }
                }
            }
        }
        return findings;
    }

    private boolean isOperationalLiteral(String line) {
        return OPERATIONAL_NUMBER.matcher(line).find()
                || OPERATIONAL_SETTING.matcher(line).find()
                || HOST_LITERAL.matcher(line).find();
    }

    private boolean isAllowedConfigurationDefault(
            Path mainSource,
            Path source,
            String line) {
        return source.equals(mainSource.resolve(
                        "com/meridian/sentinel/converter/config/ConverterProperties.java"))
                && ALLOWED_CONFIGURATION_DEFAULTS.contains(line);
    }
}
