package com.meridian.sentinel.converter.mapping;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.BusinessLine;
import com.meridian.sentinel.contract.model.Common;
import com.meridian.sentinel.contract.model.ControlType;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.contract.model.Region;
import com.meridian.sentinel.contract.model.SignMandatory;
import com.meridian.sentinel.converter.model.LegacyEvent;

import java.math.BigDecimal;
import java.util.Locale;
import java.util.Map;

public final class TradeFixMapper {

    public EnvelopeRecord map(LegacyEvent event, Action action) {
        String context = event.source() + " " + event.eventKey();
        try {
            ControlType controlType = ControlType.valueOf(
                    field(event, "eventType", context).trim().toUpperCase(Locale.ROOT));
            BusinessLine businessLine = BusinessLine.valueOf(
                    field(event, "businessLine", context).trim().toUpperCase(Locale.ROOT));
            Region region = Region.valueOf(
                    field(event, "region", context).trim().toUpperCase(Locale.ROOT));
            BigDecimal notional = new BigDecimal(
                    field(event, "notionalEur", context).replace(',', '.'));
            Common common = new Common(
                    event.eventKey(),
                    action,
                    event.businessDate(),
                    event.status(),
                    null,
                    event.lastModified(),
                    field(event, "comment", context));
            SignMandatory mandatory = new SignMandatory(
                    controlType,
                    field(event, "portfolio", context),
                    businessLine,
                    field(event, "ownerUid", context),
                    field(event, "ownerName", context),
                    region,
                    notional,
                    field(event, "currency", context));
            return new EnvelopeRecord(common, mandatory, Map.of(
                    "tradeRef", field(event, "tradeRef", context),
                    "hodName", field(event, "hodName", context)));
        } catch (IllegalArgumentException exception) {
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
