package com.meridian.sentinel.converter.cli;

import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.conversion.ConversionPipeline;
import com.meridian.sentinel.converter.conversion.ConversionResult;
import com.meridian.sentinel.converter.dualrun.DifferenceWriter;
import com.meridian.sentinel.converter.dualrun.DualRunComparator;
import com.meridian.sentinel.converter.dualrun.ManifestDiff;
import com.meridian.sentinel.converter.dualrun.ManifestDiffResult;
import com.meridian.sentinel.converter.dualrun.StateReader;
import com.meridian.sentinel.converter.dualrun.StateRow;
import com.meridian.sentinel.converter.derivation.DerivedFinalState;
import com.meridian.sentinel.converter.publish.BarrierTimeoutException;
import com.meridian.sentinel.converter.publish.KafkaClientFactory;
import com.meridian.sentinel.converter.publish.PhasedPublisher;
import com.meridian.sentinel.converter.publish.PublishException;
import com.meridian.sentinel.converter.publish.PublishMessage;
import com.meridian.sentinel.converter.publish.PublishMessageReader;
import com.meridian.sentinel.converter.publish.TopicProvisioner;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
public final class ConverterCommand implements CommandLineRunner, ExitCodeGenerator {

    private final ConverterProperties properties;
    private int exitCode;

    public ConverterCommand(ConverterProperties properties) {
        this.properties = properties;
    }

    @Override
    public void run(String... args) {
        String command = Arrays.stream(args)
                .filter(argument -> !argument.startsWith("--"))
                .findFirst()
                .orElse(null);
        if (command == null) {
            return;
        }

        switch (command) {
            case "convert" -> convert();
            case "publish" -> publish();
            case "dual" -> {
                convert();
                if (exitCode == 0) {
                    publish();
                }
            }
            case "compare" -> compare();
            default -> fail(2, "Unknown command '" + command
                    + "'. Use convert, publish, compare or dual.");
        }
    }

    @Override
    public int getExitCode() {
        return exitCode;
    }

    private void convert() {
        Path legacyDirectory = properties.getLegacyDir();
        if (!Files.isDirectory(legacyDirectory)) {
            fail(2, "converter.legacy-dir does not exist or is not a directory: "
                    + legacyDirectory);
            return;
        }
        try {
            ConversionResult result = new ConversionPipeline(properties)
                    .convert(properties.getOutputDir());
            System.out.println("Converted " + result.envelopes().size() + " messages and "
                    + result.recordCount() + " records to " + properties.getOutputDir());
        } catch (RuntimeException exception) {
            fail(1, "Conversion failed: " + exception.getMessage());
        }
    }

    private void compare() {
        try {
            Map<String, StateRow> legacyState;
            Map<String, StateRow> kafkaState;
            if (properties.getCompare().getJdbcUrl().isBlank()) {
                Map<String, StateRow> derived = new LinkedHashMap<>();
                for (DerivedFinalState state :
                        new ConversionPipeline(properties).deriveFinalStates()) {
                    derived.put(state.eventKey(), new StateRow(
                            state.eventKey(),
                            state.workflowCode(),
                            state.status(),
                            state.closed(),
                            state.versions(),
                            state.lastModified()));
                }
                legacyState = derived;
                String kafkaStateName = properties.getCompare().getKafkaState();
                Path kafkaStatePath = switch (kafkaStateName) {
                    case "initial" -> Path.of(
                            "data/expected/expected_final_state_initial.csv");
                    case "after-hospital" -> Path.of(
                            "data/expected/expected_final_state_after_hospital.csv");
                    default -> throw new IllegalArgumentException(
                            "converter.compare.kafka-state must be initial or after-hospital: "
                                    + kafkaStateName);
                };
                kafkaState = new StateReader().readCsv(kafkaStatePath);
            } else {
                StateReader reader = new StateReader();
                legacyState = reader.readJdbc(
                        properties.getCompare().getJdbcUrl(),
                        properties.getCompare().getUser(),
                        properties.getCompare().getPassword(),
                        properties.getCompare().getKafkaSchema());
                kafkaState = reader.readJdbc(
                        properties.getCompare().getJdbcUrl(),
                        properties.getCompare().getUser(),
                        properties.getCompare().getPassword(),
                        properties.getCompare().getDualSchema());
            }

            var result = new DualRunComparator()
                    .compare(legacyState, kafkaState);
            Path differences = properties.getOutputDir()
                    .resolve("dual_run_differences.csv");
            new DifferenceWriter().write(differences, result);

            ManifestDiffResult diff = new ManifestDiff().compare(
                    properties.getCompare().getManifest(), result);
            String summary = diff.resultLine();
            Files.createDirectories(properties.getOutputDir());
            Files.writeString(
                    properties.getOutputDir().resolve("dual_run_summary.txt"),
                    summary + System.lineSeparator(),
                    StandardCharsets.UTF_8);
            System.out.println(summary);
            if (!diff.matches()) {
                fail(1, "Dual-run comparison found differences");
            } else {
                exitCode = 0;
            }
        } catch (IllegalArgumentException exception) {
            fail(2, exception.getMessage());
        } catch (RuntimeException | java.io.IOException exception) {
            fail(2, "Dual-run comparison could not be completed: "
                    + exception.getMessage());
        }
    }

    private void publish() {
        List<PublishMessage> messages;
        try {
            messages = new PublishMessageReader()
                    .read(properties.getOutputDir(), properties);
        } catch (IOException | IllegalArgumentException exception) {
            fail(2, "Cannot read publish output: " + exception.getMessage());
            return;
        }

        try (AdminClient adminClient = KafkaClientFactory.createAdminClient(properties);
             KafkaProducer<String, byte[]> producer =
                     KafkaClientFactory.createProducer(properties)) {
            new TopicProvisioner().provision(adminClient, properties);
            int delivered = new PhasedPublisher(producer, adminClient, properties)
                    .publish(messages);
            System.out.println("Published and verified " + delivered + " messages");
        } catch (BarrierTimeoutException exception) {
            fail(3, exception.getMessage());
        } catch (IllegalArgumentException exception) {
            fail(2, exception.getMessage());
        } catch (PublishException exception) {
            fail(4, "Publishing failed after " + exception.deliveredMessages()
                    + " delivered messages: " + exception.getMessage());
        } catch (RuntimeException exception) {
            fail(4, "Publishing failed: " + exception.getMessage());
        }
    }

    private void fail(int code, String message) {
        exitCode = code;
        System.err.println(message);
    }
}
