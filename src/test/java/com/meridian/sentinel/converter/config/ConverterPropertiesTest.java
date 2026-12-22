package com.meridian.sentinel.converter.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.FileSystemResource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.LocalTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ConverterPropertiesTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class))
            .withInitializer(context -> {
                List<PropertySource<?>> sources;
                try {
                    sources = new YamlPropertySourceLoader()
                            .load("phase-one-defaults",
                                    new FileSystemResource("config/application.yml"));
                } catch (IOException exception) {
                    throw new UncheckedIOException(exception);
                }
                for (PropertySource<?> source : sources) {
                    context.getEnvironment().getPropertySources().addLast(source);
                }
            })
            .withUserConfiguration(PropertiesConfiguration.class);

    @Test
    void bindsEveryDefaultConfigurationKey() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            ConverterProperties properties = context.getBean(ConverterProperties.class);
            assertThat(properties.getLegacyDir()).hasToString("data\\legacy");
            assertThat(properties.getOutputDir()).hasToString("out");
            assertThat(properties.getDays()).isEmpty();
            assertThat(properties.getBatchSize()).isEqualTo(50);
            assertThat(properties.getGeneratedAtTime()).isEqualTo(LocalTime.of(19, 0));
            assertThat(properties.getContractVersion()).isEqualTo("1.0");
            assertThat(properties.getContract().isValidateFormats()).isTrue();
            assertThat(properties.getInitialStatus())
                    .containsEntry("default", "OPEN")
                    .containsEntry("PNL_SIGNOFF", "PENDING");
            assertThat(properties.getClosingStatuses())
                    .containsExactly("SIGNED", "JUSTIFIED", "CLOSED", "RESOLVED");
            assertThat(properties.getTimezoneAssumption().getLimitguardCredit()).isEqualTo("UTC");
            assertThat(properties.getOnRegression()).isEqualTo(ConverterProperties.OnRegression.FAIL);
            assertThat(properties.getLimitguard().isRequireContext()).isTrue();
            assertThat(properties.getKafka().getBootstrapServers()).isEqualTo("127.0.0.1:9092");
            assertThat(properties.getKafka().getTopicSuffix()).isEmpty();
            assertThat(properties.getKafka().isCreateTopics()).isFalse();
            assertThat(properties.getKafka().getPartitions()).isEqualTo(3);
            assertThat(properties.getKafka().getSendTimeoutMs()).isEqualTo(10_000);
            assertThat(properties.getKafka().getAcks()).isEqualTo("all");
            assertThat(properties.getBarrier().isEnabled()).isFalse();
            assertThat(properties.getBarrier().getGroupIds())
                    .containsKeys("sign", "alert", "breach");
            assertThat(properties.getBarrier().getPollIntervalMs()).isEqualTo(1_000);
            assertThat(properties.getBarrier().getTimeoutS()).isEqualTo(120);
            assertThat(properties.getCompare().getKafkaSchema()).isEqualTo("sentinel");
            assertThat(properties.getCompare().getDualSchema()).isEqualTo("sentinel_dual");
            assertThat(properties.getCompare().getJdbcUrl()).isEmpty();
            assertThat(properties.getCompare().getUser()).isEmpty();
            assertThat(properties.getCompare().getPassword()).isEmpty();
            assertThat(properties.getCompare().getManifest())
                    .hasToString("data\\expected\\expected_dual_run_differences.csv");
            assertThat(properties.getCompare().getKafkaState()).isEqualTo("initial");
        });
    }

    @Test
    void rejectsZeroBatchSizeAndNamesTheKey() {
        contextRunner
                .withPropertyValues("converter.batch-size=0")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasStackTraceContaining("batchSize")
                            .hasStackTraceContaining("must be greater than or equal to 1");
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class PropertiesConfiguration {

        @Bean
        ConverterProperties converterProperties() {
            return new ConverterProperties();
        }
    }
}
