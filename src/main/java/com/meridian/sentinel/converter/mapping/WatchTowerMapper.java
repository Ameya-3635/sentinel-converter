package com.meridian.sentinel.converter.mapping;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.AlertMandatory;
import com.meridian.sentinel.contract.model.AlertType;
import com.meridian.sentinel.contract.model.Common;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.converter.model.LegacyEvent;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;

public final class WatchTowerMapper {

    public EnvelopeRecord map(LegacyEvent event, Action action) {
        String context = event.source() + " " + event.eventKey();
        String alertTypeText = field(event, "alertType", context);
        String subjects = field(event, "subjectIds", context);
        try {
            AlertType alertType = AlertType.valueOf(alertTypeText.trim().toUpperCase(Locale.ROOT));
            AlertMandatory mandatory = new AlertMandatory(
                    alertType,
                    Arrays.asList(subjects.split(",")),
                    field(event, "escalatedTo", context),
                    field(event, "reviewerUid", context),
                    field(event, "policyCode", context));
            Common common = new Common(
                    event.eventKey(),
                    action,
                    event.businessDate(),
                    event.status(),
                    null,
                    event.lastModified(),
                    field(event, "comment", context));
            return new EnvelopeRecord(common, mandatory, Map.of("channel",
                    field(event, "channel", context)));
        } catch (java.lang.IllegalArgumentException exception) {
            throw new IllegalArgumentException(context + ": " + exception.getMessage(), exception);
        }
    }

    private String field(LegacyEvent event, String name, String context) {
        String value = event.fields().get(name);
        if (value == null || (value.isBlank() && !"comment".equals(name))) {
            throw new IllegalArgumentException(context + ": missing " + name);
        }
        return value;
    }
}
