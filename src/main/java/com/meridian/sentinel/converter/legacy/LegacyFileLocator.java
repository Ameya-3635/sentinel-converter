package com.meridian.sentinel.converter.legacy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public final class LegacyFileLocator {

    private static final Map<Source, Pattern> PATTERNS = Map.of(
            Source.LEDGERONE, Pattern.compile("ledgerone_signoff_(\\d{8})\\.json"),
            Source.TRADEFIX, Pattern.compile("TRADEFIX_EVENTS_(\\d{8})\\.csv"),
            Source.WATCHTOWER, Pattern.compile("watchtower_alerts_(\\d{8})\\.xml"),
            Source.LIMITGUARD, Pattern.compile("limitguard_context_(\\d{8})\\.xml"));

    public List<LocatedFile> locate(Path legacyDirectory, Source source, List<LocalDate> requestedDays) {
        Path sourceDirectory = legacyDirectory.resolve(source.directoryName());
        if (!Files.isDirectory(sourceDirectory)) {
            throw new IllegalArgumentException("Missing legacy source directory " + sourceDirectory);
        }

        List<LocatedFile> files = new ArrayList<>();
        Pattern pattern = PATTERNS.get(source);
        try (Stream<Path> paths = Files.list(sourceDirectory)) {
            paths.filter(Files::isRegularFile)
                    .forEach(path -> match(path, pattern).ifPresent(files::add));
        } catch (IOException exception) {
            throw new IllegalStateException("Cannot list " + sourceDirectory, exception);
        }

        files.sort(Comparator.comparing(LocatedFile::businessDate));
        List<LocalDate> available = files.stream().map(LocatedFile::businessDate).toList();
        if (!requestedDays.isEmpty()) {
            List<LocalDate> missing = requestedDays.stream()
                    .filter(day -> !available.contains(day))
                    .toList();
            if (!missing.isEmpty()) {
                throw new IllegalArgumentException("Missing " + source.name() + " days " + missing
                        + " under " + sourceDirectory);
            }
            return files.stream()
                    .filter(file -> requestedDays.contains(file.businessDate()))
                    .toList();
        }
        return List.copyOf(files);
    }

    private java.util.Optional<LocatedFile> match(Path path, Pattern pattern) {
        Matcher matcher = pattern.matcher(path.getFileName().toString());
        if (!matcher.matches()) {
            return java.util.Optional.empty();
        }
        try {
            LocalDate date = LocalDate.parse(matcher.group(1),
                    java.time.format.DateTimeFormatter.BASIC_ISO_DATE);
            return java.util.Optional.of(new LocatedFile(date, path));
        } catch (DateTimeParseException exception) {
            throw new IllegalArgumentException("Invalid date in legacy file " + path, exception);
        }
    }

    public enum Source {
        LEDGERONE("ledgerone"),
        TRADEFIX("tradefix"),
        WATCHTOWER("watchtower"),
        LIMITGUARD("limitguard");

        private final String directoryName;

        Source(String directoryName) {
            this.directoryName = directoryName;
        }

        public String directoryName() {
            return directoryName;
        }
    }

    public record LocatedFile(LocalDate businessDate, Path path) {
    }
}
