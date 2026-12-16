package com.meridian.sentinel.converter.publish;

import com.meridian.sentinel.converter.envelope.ManifestEntry;

public record PublishMessage(ManifestEntry metadata, byte[] payload) {
}
