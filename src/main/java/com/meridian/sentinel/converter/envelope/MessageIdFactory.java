package com.meridian.sentinel.converter.envelope;

import com.meridian.sentinel.contract.EnvelopeBuilder;
import com.meridian.sentinel.contract.EnvelopeSerializer;
import com.meridian.sentinel.contract.model.Envelope;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.contract.model.Header;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

public final class MessageIdFactory {

    private static final DateTimeFormatter BASIC_DATE = DateTimeFormatter.BASIC_ISO_DATE;
    private final EnvelopeBuilder builder;
    private final EnvelopeSerializer serializer;

    public MessageIdFactory(EnvelopeBuilder builder) {
        this(builder, new EnvelopeSerializer());
    }

    MessageIdFactory(EnvelopeBuilder builder, EnvelopeSerializer serializer) {
        this.builder = Objects.requireNonNull(builder, "builder");
        this.serializer = Objects.requireNonNull(serializer, "serializer");
    }

    public Envelope build(Header header, List<EnvelopeRecord> records, int phase, int batch) {
        String prefix = header.sourceSystem().name() + "-"
                + header.businessDate().format(BASIC_DATE)
                + "-CNV" + phase
                + "-" + String.format("%03d", batch);
        Header provisionalHeader = new Header(
                header.modelCode(), header.workflowCode(), header.sourceSystem(),
                prefix, header.generatedAt(), header.businessDate(),
                header.contractVersion(), header.recordCount());
        Envelope provisional = builder.build(provisionalHeader, records);
        String hash = HexFormat.of().formatHex(digest(serializer.toBytes(provisional)))
                .substring(0, 8);
        Header finalHeader = new Header(
                header.modelCode(), header.workflowCode(), header.sourceSystem(),
                prefix + "-" + hash, header.generatedAt(), header.businessDate(),
                header.contractVersion(), header.recordCount());
        return builder.build(finalHeader, records);
    }

    private static byte[] digest(byte[] input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }
}
