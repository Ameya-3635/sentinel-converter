package com.meridian.sentinel.converter.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Validated
@ConfigurationProperties(prefix = "converter")
public class ConverterProperties {

    @NotNull
    private Path legacyDir = Path.of("data/legacy");
    @NotNull
    private Path outputDir = Path.of("out");
    @NotNull
    private List<LocalDate> days = new ArrayList<>();
    @Min(1)
    private int batchSize = 50;
    @NotNull
    private LocalTime generatedAtTime = LocalTime.of(19, 0);
    @NotBlank
    private String contractVersion = "1.0";
    @Valid
    @NotNull
    private Contract contract = new Contract();
    @NotNull
    private Map<String, String> initialStatus = defaultInitialStatuses();
    @NotEmpty
    private List<String> closingStatuses =
            new ArrayList<>(List.of("SIGNED", "JUSTIFIED", "CLOSED", "RESOLVED"));
    @Valid
    @NotNull
    private TimezoneAssumption timezoneAssumption = new TimezoneAssumption();
    @NotNull
    private OnRegression onRegression = OnRegression.FAIL;
    @Valid
    @NotNull
    private LimitGuard limitguard = new LimitGuard();
    @Valid
    @NotNull
    private Kafka kafka = new Kafka();
    @Valid
    @NotNull
    private Barrier barrier = new Barrier();
    @Valid
    @NotNull
    private Compare compare = new Compare();

    public Path getLegacyDir() {
        return legacyDir;
    }

    public void setLegacyDir(Path legacyDir) {
        this.legacyDir = legacyDir;
    }

    public Path getOutputDir() {
        return outputDir;
    }

    public void setOutputDir(Path outputDir) {
        this.outputDir = outputDir;
    }

    public List<LocalDate> getDays() {
        return days;
    }

    public void setDays(List<LocalDate> days) {
        this.days = days;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public LocalTime getGeneratedAtTime() {
        return generatedAtTime;
    }

    public void setGeneratedAtTime(LocalTime generatedAtTime) {
        this.generatedAtTime = generatedAtTime;
    }

    public String getContractVersion() {
        return contractVersion;
    }

    public void setContractVersion(String contractVersion) {
        this.contractVersion = contractVersion;
    }

    public Contract getContract() {
        return contract;
    }

    public void setContract(Contract contract) {
        this.contract = contract;
    }

    public Map<String, String> getInitialStatus() {
        return initialStatus;
    }

    public void setInitialStatus(Map<String, String> initialStatus) {
        this.initialStatus = initialStatus;
    }

    public List<String> getClosingStatuses() {
        return closingStatuses;
    }

    public void setClosingStatuses(List<String> closingStatuses) {
        this.closingStatuses = closingStatuses;
    }

    public TimezoneAssumption getTimezoneAssumption() {
        return timezoneAssumption;
    }

    public void setTimezoneAssumption(TimezoneAssumption timezoneAssumption) {
        this.timezoneAssumption = timezoneAssumption;
    }

    public OnRegression getOnRegression() {
        return onRegression;
    }

    public void setOnRegression(OnRegression onRegression) {
        this.onRegression = onRegression;
    }

    public LimitGuard getLimitguard() {
        return limitguard;
    }

    public void setLimitguard(LimitGuard limitguard) {
        this.limitguard = limitguard;
    }

    public Kafka getKafka() {
        return kafka;
    }

    public void setKafka(Kafka kafka) {
        this.kafka = kafka;
    }

    public Barrier getBarrier() {
        return barrier;
    }

    public void setBarrier(Barrier barrier) {
        this.barrier = barrier;
    }

    public Compare getCompare() {
        return compare;
    }

    public void setCompare(Compare compare) {
        this.compare = compare;
    }

    private static Map<String, String> defaultInitialStatuses() {
        Map<String, String> statuses = new HashMap<>();
        statuses.put("default", "OPEN");
        statuses.put("PNL_SIGNOFF", "PENDING");
        return statuses;
    }

    public enum OnRegression {
        FAIL, SKIP
    }

    public static final class Contract {
        private boolean validateFormats = true;

        public boolean isValidateFormats() {
            return validateFormats;
        }

        public void setValidateFormats(boolean validateFormats) {
            this.validateFormats = validateFormats;
        }
    }

    public static final class TimezoneAssumption {
        @NotBlank
        private String limitguardCredit = ZoneId.of("UTC").getId();

        public String getLimitguardCredit() {
            return limitguardCredit;
        }

        public void setLimitguardCredit(String limitguardCredit) {
            this.limitguardCredit = limitguardCredit;
        }
    }

    public static final class LimitGuard {
        private boolean requireContext = true;

        public boolean isRequireContext() {
            return requireContext;
        }

        public void setRequireContext(boolean requireContext) {
            this.requireContext = requireContext;
        }
    }

    public static final class Kafka {
        @NotBlank
        private String bootstrapServers = "127.0.0.1:9092";
        @NotNull
        private String topicSuffix = "";
        private boolean createTopics;
        @Min(1)
        private int partitions = 3;
        @Min(1)
        private long sendTimeoutMs = 10_000;
        @NotBlank
        private String acks = "all";

        public String getBootstrapServers() {
            return bootstrapServers;
        }

        public void setBootstrapServers(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
        }

        public String getTopicSuffix() {
            return topicSuffix;
        }

        public void setTopicSuffix(String topicSuffix) {
            this.topicSuffix = topicSuffix;
        }

        public boolean isCreateTopics() {
            return createTopics;
        }

        public void setCreateTopics(boolean createTopics) {
            this.createTopics = createTopics;
        }

        public int getPartitions() {
            return partitions;
        }

        public void setPartitions(int partitions) {
            this.partitions = partitions;
        }

        public long getSendTimeoutMs() {
            return sendTimeoutMs;
        }

        public void setSendTimeoutMs(long sendTimeoutMs) {
            this.sendTimeoutMs = sendTimeoutMs;
        }

        public String getAcks() {
            return acks;
        }

        public void setAcks(String acks) {
            this.acks = acks;
        }
    }

    public static final class Barrier {
        private boolean enabled = false;
        @NotNull
        private Map<String, String> groupIds = new HashMap<>(Map.of(
                "sign", "",
                "alert", "",
                "breach", ""));
        @Min(1)
        private long pollIntervalMs = 1_000;
        @Min(1)
        private long timeoutS = 120;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Map<String, String> getGroupIds() {
            return groupIds;
        }

        public void setGroupIds(Map<String, String> groupIds) {
            this.groupIds = groupIds;
        }

        public long getPollIntervalMs() {
            return pollIntervalMs;
        }

        public void setPollIntervalMs(long pollIntervalMs) {
            this.pollIntervalMs = pollIntervalMs;
        }

        public long getTimeoutS() {
            return timeoutS;
        }

        public void setTimeoutS(long timeoutS) {
            this.timeoutS = timeoutS;
        }
    }

    public static final class Compare {
        @NotBlank
        private String kafkaSchema = "sentinel";
        @NotBlank
        private String dualSchema = "sentinel_dual";
        @NotNull
        private String jdbcUrl = "";
        @NotNull
        private String user = "";
        @NotNull
        private String password = "";
        @NotNull
        private Path manifest = Path.of("data/expected/expected_dual_run_differences.csv");
        @NotBlank
        private String kafkaState = "initial";

        public String getKafkaSchema() {
            return kafkaSchema;
        }

        public void setKafkaSchema(String kafkaSchema) {
            this.kafkaSchema = kafkaSchema;
        }

        public String getDualSchema() {
            return dualSchema;
        }

        public void setDualSchema(String dualSchema) {
            this.dualSchema = dualSchema;
        }

        public String getJdbcUrl() {
            return jdbcUrl;
        }

        public void setJdbcUrl(String jdbcUrl) {
            this.jdbcUrl = jdbcUrl;
        }

        public String getUser() {
            return user;
        }

        public void setUser(String user) {
            this.user = user;
        }

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }

        public Path getManifest() {
            return manifest;
        }

        public void setManifest(Path manifest) {
            this.manifest = manifest;
        }

        public String getKafkaState() {
            return kafkaState;
        }

        public void setKafkaState(String kafkaState) {
            this.kafkaState = kafkaState;
        }
    }
}
