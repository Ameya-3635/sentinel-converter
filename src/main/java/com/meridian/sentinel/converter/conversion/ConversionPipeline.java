package com.meridian.sentinel.converter.conversion;

import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeSerializer;
import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.Envelope;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.contract.model.SourceSystem;
import com.meridian.sentinel.contract.model.WorkflowCode;
import com.meridian.sentinel.converter.config.ConverterProperties;
import com.meridian.sentinel.converter.derivation.ActionDerivationService;
import com.meridian.sentinel.converter.derivation.DerivedEvent;
import com.meridian.sentinel.converter.derivation.DerivedFinalState;
import com.meridian.sentinel.converter.envelope.EnvelopeFactory;
import com.meridian.sentinel.converter.envelope.JsonlWriter;
import com.meridian.sentinel.converter.envelope.ManifestEntry;
import com.meridian.sentinel.converter.legacy.LedgerOneParser;
import com.meridian.sentinel.converter.legacy.LegacyFileLocator;
import com.meridian.sentinel.converter.legacy.LimitGuardParser;
import com.meridian.sentinel.converter.legacy.TradeFixParser;
import com.meridian.sentinel.converter.legacy.WatchTowerParser;
import com.meridian.sentinel.converter.mapping.LedgerOneMapper;
import com.meridian.sentinel.converter.mapping.LimitGuardMapper;
import com.meridian.sentinel.converter.mapping.TradeFixMapper;
import com.meridian.sentinel.converter.mapping.WatchTowerMapper;
import com.meridian.sentinel.converter.model.DayState;
import com.meridian.sentinel.converter.model.LegacyEvent;
import com.meridian.sentinel.converter.validation.ContractValidationGate;

import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class ConversionPipeline {

    private static final List<SourceSystem> SOURCE_ORDER = List.of(
            SourceSystem.LEDGERONE,
            SourceSystem.TRADEFIX,
            SourceSystem.WATCHTOWER,
            SourceSystem.LIMITGUARD);

    private final ConverterProperties properties;
    private final LegacyFileLocator locator = new LegacyFileLocator();
    private final LedgerOneParser ledgerOneParser = new LedgerOneParser();
    private final TradeFixParser tradeFixParser = new TradeFixParser();
    private final WatchTowerParser watchTowerParser = new WatchTowerParser();
    private final LimitGuardParser limitGuardParser;
    private final LedgerOneMapper ledgerOneMapper = new LedgerOneMapper();
    private final TradeFixMapper tradeFixMapper = new TradeFixMapper();
    private final WatchTowerMapper watchTowerMapper = new WatchTowerMapper();
    private final LimitGuardMapper limitGuardMapper = new LimitGuardMapper();
    private final EnvelopeFactory envelopeFactory;
    private final ContractValidationGate validationGate;
    private final EnvelopeSerializer serializer = new EnvelopeSerializer();
    private final JsonlWriter writer = new JsonlWriter();

    public ConversionPipeline(ConverterProperties properties) {
        this(properties, ContractOptions.builder()
                .supportedVersion(properties.getContractVersion())
                .validateFormats(properties.getContract().isValidateFormats())
                .build());
    }

    public ConversionPipeline(ConverterProperties properties, ContractOptions options) {
        this.properties = Objects.requireNonNull(properties, "properties");
        Objects.requireNonNull(options, "options");
        if (!options.validateFormats()) {
            throw new IllegalArgumentException("converter.contract.validate-formats must remain true");
        }
        if (!properties.getContractVersion().equals(options.supportedVersion())) {
            throw new IllegalArgumentException("Configured contract version "
                    + properties.getContractVersion()
                    + " does not match contract-supported version "
                    + options.supportedVersion());
        }
        this.limitGuardParser = new LimitGuardParser(properties);
        this.envelopeFactory = new EnvelopeFactory(properties, options);
        this.validationGate = new ContractValidationGate(options);
    }

    public ConversionResult convert(Path outputDirectory) {
        List<Envelope> envelopes = buildEnvelopes();
        int records = 0;
        for (Envelope envelope : envelopes) {
            validationGate.validate(serializer.toBytes(envelope));
            records += envelope.records().size();
        }
        List<ManifestEntry> manifest = writer.write(
                outputDirectory, envelopes, properties.getKafka().getTopicSuffix());
        return new ConversionResult(envelopes, manifest, records);
    }

    public List<Envelope> buildEnvelopes() {
        List<LocalDate> days = properties.getDays();
        if (days.isEmpty()) {
            days = locator.locate(
                            properties.getLegacyDir(),
                            LegacyFileLocator.Source.LEDGERONE,
                            List.of())
                    .stream()
                    .map(LegacyFileLocator.LocatedFile::businessDate)
                    .sorted()
                    .toList();
        }
        ActionDerivationService derivation = new ActionDerivationService(properties);
        List<Envelope> result = new ArrayList<>();
        for (LocalDate day : days.stream().sorted().toList()) {
            Map<SourceSystem, List<LegacyEvent>> sourceEvents = loadDay(day);
            List<LegacyEvent> allEvents = new ArrayList<>();
            for (SourceSystem source : SOURCE_ORDER) {
                allEvents.addAll(sourceEvents.getOrDefault(source, List.of()));
            }
            List<DerivedEvent> derived = derivation.derive(new DayState(day, allEvents));
            for (int phase = 1; phase <= 2; phase++) {
                for (SourceSystem source : SOURCE_ORDER) {
                    int currentPhase = phase;
                    List<DerivedEvent> sourcePhase = derived.stream()
                            .filter(event -> event.phase() == currentPhase)
                            .filter(event -> event.event().source() == source)
                            .toList();
                    if (sourcePhase.isEmpty()) {
                        continue;
                    }
                    WorkflowCode workflow = sourcePhase.get(0).event().workflow();
                    if (sourcePhase.stream()
                            .anyMatch(event -> event.event().workflow() != workflow)) {
                        throw new IllegalStateException(
                                "Mixed workflows for " + source + " on " + day);
                    }
                    result.addAll(envelopeFactory.build(
                            source, workflow, day, phase, sourcePhase, this::map));
                }
            }
        }
        return List.copyOf(result);
    }

    public List<DerivedFinalState> deriveFinalStates() {
        ActionDerivationService derivation = new ActionDerivationService(properties);
        List<LocalDate> days = properties.getDays();
        if (days.isEmpty()) {
            days = locator.locate(
                            properties.getLegacyDir(),
                            LegacyFileLocator.Source.LEDGERONE,
                            List.of())
                    .stream()
                    .map(LegacyFileLocator.LocatedFile::businessDate)
                    .sorted()
                    .toList();
        }
        for (LocalDate day : days.stream().sorted().toList()) {
            Map<SourceSystem, List<LegacyEvent>> sourceEvents = loadDay(day);
            List<LegacyEvent> allEvents = new ArrayList<>();
            for (SourceSystem source : SOURCE_ORDER) {
                allEvents.addAll(sourceEvents.getOrDefault(source, List.of()));
            }
            derivation.derive(new DayState(day, allEvents));
        }
        return derivation.finalStates();
    }

    private Map<SourceSystem, List<LegacyEvent>> loadDay(LocalDate day) {
        String basicDate = day.toString().replace("-", "");
        Path legacy = properties.getLegacyDir();
        Map<SourceSystem, List<LegacyEvent>> events = new EnumMap<>(SourceSystem.class);
        events.put(SourceSystem.LEDGERONE, ledgerOneParser.parse(
                legacy.resolve("ledgerone/ledgerone_signoff_" + basicDate + ".json")));
        events.put(SourceSystem.TRADEFIX, tradeFixParser.parse(
                legacy.resolve("tradefix/TRADEFIX_EVENTS_" + basicDate + ".csv")));
        events.put(SourceSystem.WATCHTOWER, watchTowerParser.parse(
                legacy.resolve("watchtower/watchtower_alerts_" + basicDate + ".xml")));
        events.put(SourceSystem.LIMITGUARD,
                limitGuardParser.parseDay(legacy.resolve("limitguard"), day));
        return events;
    }

    private EnvelopeRecord map(DerivedEvent event) {
        LegacyEvent legacy = event.event();
        Action action = event.action();
        return switch (legacy.source()) {
            case LEDGERONE -> ledgerOneMapper.map(legacy, action);
            case TRADEFIX -> tradeFixMapper.map(legacy, action);
            case WATCHTOWER -> watchTowerMapper.map(legacy, action);
            case LIMITGUARD -> limitGuardMapper.map(legacy, action);
        };
    }
}
