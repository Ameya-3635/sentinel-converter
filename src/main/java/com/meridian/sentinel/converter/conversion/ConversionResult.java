package com.meridian.sentinel.converter.conversion;

import com.meridian.sentinel.contract.model.Envelope;
import com.meridian.sentinel.converter.envelope.ManifestEntry;

import java.util.List;

public record ConversionResult(
        List<Envelope> envelopes,
        List<ManifestEntry> manifest,
        int recordCount) {

    public ConversionResult {
        envelopes = List.copyOf(envelopes);
        manifest = List.copyOf(manifest);
    }
}
