package com.meridian.sentinel.converter.envelope;

import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeBuilder;
import com.meridian.sentinel.contract.model.Envelope;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.contract.model.Header;
import com.meridian.sentinel.contract.model.ModelCode;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.contract.model.WorkflowCode;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.derivation.DerivedEvent;

import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

public final class EnvelopeFactory {

    private final int batchSize;
    private final LocalTime generatedAtTime;
    private final String contractVersion;
    private final MessageIdFactory messageIds;

    public EnvelopeFactory(ConverterProperties properties, ContractOptions options) {
        Objects.requireNonNull(properties, "properties");
        Objects.requireNonNull(options, "options");
        if (!options.validateFormats()) {
            throw new IllegalArgumentException("converter contract format validation must remain enabled");
        }
        this.batchSize = properties.getBatchSize();
        this.generatedAtTime = properties.getGeneratedAtTime();
        this.contractVersion = options.supportedVersion();
        this.messageIds = new MessageIdFactory(new EnvelopeBuilder(options));
    }

    public List<Envelope> build(SourceSystem source, WorkflowCode workflow,
                                LocalDate businessDate, int phase,
                                List<DerivedEvent> events,
                                java.util.function.Function<DerivedEvent, EnvelopeRecord> mapper) {
        List<EnvelopeRecord> records = events.stream()
                .map(mapper)
                .sorted(Comparator.comparing(
                                (EnvelopeRecord record) -> record.common().lastModified())
                        .thenComparing(record -> record.common().eventKey()))
                .toList();
        List<Envelope> envelopes = new ArrayList<>();
        for (int offset = 0; offset < records.size(); offset += batchSize) {
            List<EnvelopeRecord> batch = records.subList(
                    offset, Math.min(offset + batchSize, records.size()));
            Header header = new Header(
                    modelFor(workflow),
                    workflow,
                    source,
                    "",
                    businessDate.atTime(generatedAtTime).atOffset(ZoneOffset.UTC),
                    businessDate,
                    contractVersion,
                    batch.size());
            envelopes.add(messageIds.build(header, batch, phase, envelopes.size() + 1));
        }
        return List.copyOf(envelopes);
    }

    private ModelCode modelFor(WorkflowCode workflow) {
        return switch (workflow) {
            case PNL_SIGNOFF, TRADE_AMEND -> ModelCode.SIGN;
            case COMMS_ALERT -> ModelCode.ALERT;
            case MANDATE_BREACH -> ModelCode.BREACH;
        };
    }
}
