package com.meridian.sentinel.converter.envelope;

import com.meridian.sentinel.contract.model.SourceSystem;

import java.time.LocalDate;

public record ManifestEntry(
        int seq,
        String topic,
        String messageId,
        SourceSystem sourceSystem,
        LocalDate businessDate,
        int phase,
        int recordCount,
        String kafkaKey) {
}
