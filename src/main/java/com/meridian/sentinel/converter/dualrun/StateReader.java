package com.meridian.sentinel.converter.dualrun;

import com.meridian.sentinel.contract.model.WorkflowCode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class StateReader {

    public Map<String, StateRow> readCsv(Path path) {
        if (!Files.isRegularFile(path)) {
            throw new IllegalArgumentException(
                    "Kafka-state CSV does not exist or is not a file: " + path);
        }
        try {
            Map<String, StateRow> rows = new LinkedHashMap<>();
            List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
            if (lines.isEmpty()) {
                throw new IllegalArgumentException("Kafka-state CSV is empty: " + path);
            }
            for (String line : lines.subList(1, lines.size())) {
                if (line.isBlank()) {
                    continue;
                }
                String[] fields = line.split(",", -1);
                if (fields.length != 6) {
                    throw new IllegalArgumentException(
                            "Invalid Kafka-state CSV row in " + path + ": " + line);
                }
                boolean closed = parseClosed(fields[3], path, line);
                StateRow row = new StateRow(
                        fields[0],
                        WorkflowCode.valueOf(fields[1]),
                        fields[2],
                        closed,
                        Integer.parseInt(fields[4]),
                        OffsetDateTime.parse(fields[5]));
                rows.put(row.eventKey(), row);
            }
            return rows;
        } catch (IOException exception) {
            throw new IllegalArgumentException(
                    "Cannot read Kafka-state CSV " + path, exception);
        } catch (IllegalArgumentException exception) {
            if (exception.getMessage() != null
                    && exception.getMessage().startsWith("Invalid")) {
                throw exception;
            }
            throw new IllegalArgumentException(
                    "Invalid Kafka-state CSV " + path + ": " + exception.getMessage(),
                    exception);
        }
    }

    public Map<String, StateRow> readJdbc(
            String jdbcUrl,
            String user,
            String password,
            String schema) {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            throw new IllegalArgumentException(
                    "converter.compare.jdbc-url must be configured for JDBC comparison");
        }
        if (!schema.matches("[A-Za-z_][A-Za-z0-9_$]*")) {
            throw new IllegalArgumentException(
                    "Invalid database schema name: " + schema);
        }
        String quotedSchema = schema.replace("\"", "\"\"");
        String sql = "SELECT \"eventKey\", \"workflowCode\", \"status\", \"closed\", "
                + "\"versions\", \"lastModified\" FROM \"" + quotedSchema
                + "\".\"V_STATE_EXPORT\"";
        try (Connection connection = DriverManager.getConnection(
                jdbcUrl, user, password);
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            Map<String, StateRow> rows = new LinkedHashMap<>();
            while (result.next()) {
                String closedValue = result.getString("closed");
                boolean closed = parseClosed(closedValue, Path.of(schema), sql);
                StateRow row = new StateRow(
                        result.getString("eventKey"),
                        WorkflowCode.valueOf(result.getString("workflowCode")),
                        result.getString("status"),
                        closed,
                        result.getInt("versions"),
                        OffsetDateTime.parse(result.getString("lastModified")));
                rows.put(row.eventKey(), row);
            }
            return rows;
        } catch (SQLException exception) {
            throw new IllegalArgumentException(
                    "Cannot read schema " + schema + " view V_STATE_EXPORT: "
                            + exception.getMessage(),
                    exception);
        }
    }

    private boolean parseClosed(String value, Path source, String row) {
        if ("True".equals(value)) {
            return true;
        }
        if ("False".equals(value)) {
            return false;
        }
        throw new IllegalArgumentException(
                "Invalid closed value '" + value + "' in " + source + ": " + row);
    }
}
