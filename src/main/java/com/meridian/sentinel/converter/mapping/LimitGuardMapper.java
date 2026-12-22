package com.meridian.sentinel.converter.mapping;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.BreachMandatory;
import com.meridian.sentinel.contract.model.BreachType;
import com.meridian.sentinel.contract.model.Common;
import com.meridian.sentinel.contract.model.DeskFamily;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.converter.model.LegacyEvent;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class LimitGuardMapper {

    public EnvelopeRecord map(LegacyEvent event, Action action) {
        String context = event.source() + " " + event.eventKey();
        try {
            DeskFamily deskFamily = DeskFamily.valueOf(
                    field(event, "deskFamily", context).trim().toUpperCase(Locale.ROOT));
            BreachType breachType = BreachType.valueOf(
                    field(event, "breachType", context).trim().toUpperCase(Locale.ROOT));
            BreachMandatory mandatory = new BreachMandatory(
                    deskFamily,
                    breachType,
                    field(event, "bookCode", context),
                    decimal(event, "breachValue", context),
                    decimal(event, "limitValue", context),
                    field(event, "strategyOwnerUid", context),
                    Boolean.parseBoolean(field(event, "isTechnical", context)),
                    currency(event, deskFamily, context));
            Common common = new Common(
                    event.eventKey(),
                    action,
                    event.businessDate(),
                    event.status(),
                    null,
                    event.lastModified(),
                    null);
            return new EnvelopeRecord(common, mandatory,
                    Map.of("context", Map.of("limits", contextLimits(event, context))));
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException(context + ": " + exception.getMessage(), exception);
        }
    }

    private BigDecimal decimal(LegacyEvent event, String name, String context) {
        try {
            return new BigDecimal(field(event, name, context));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(context + ": invalid " + name, exception);
        }
    }

    private String currency(LegacyEvent event, DeskFamily deskFamily, String context) {
        String value = event.fields().get("currency");
        if (value == null || value.isBlank()) {
            if (deskFamily == DeskFamily.RATES) {
                throw new IllegalArgumentException(context + ": missing currency");
            }
            return null;
        }
        return value;
    }

    private List<Map<String, String>> contextLimits(LegacyEvent event, String context) {
        int count;
        try {
            count = Integer.parseInt(field(event, "contextLimitCount", context));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(context + ": invalid contextLimitCount", exception);
        }
        List<Map<String, String>> limits = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            Map<String, String> limit = new LinkedHashMap<>();
            String prefix = "contextLimit." + index + ".";
            limit.put("limitName", field(event, prefix + "limitName", context));
            limit.put("riskType", field(event, prefix + "riskType", context));
            limit.put("level", field(event, prefix + "level", context));
            limit.put("ccy", field(event, prefix + "ccy", context));
            limits.add(limit);
        }
        return List.copyOf(limits);
    }

    private String field(LegacyEvent event, String name, String context) {
        String value = event.fields().get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(context + ": missing " + name);
        }
        return value;
    }
}
