package com.meridian.sentinel.converter.mapping;

import com.meridian.sentinel.contract.model.Action;
import com.meridian.sentinel.contract.model.BusinessLine;
import com.meridian.sentinel.contract.model.Common;
import com.meridian.sentinel.contract.model.ControlType;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.contract.model.Region;
import com.meridian.sentinel.contract.model.SignMandatory;
import com.meridian.sentinel.converter.model.LegacyEvent;

import java.util.Locale;
import java.util.Map;

public final class LedgerOneMapper {

    public EnvelopeRecord map(LegacyEvent event, Action action) {
        String context = event.source() + " " + event.eventKey();
        String businessLineText = field(event, "globalBusinessLine", context);
        String regionText = field(event, "region", context);
        try {
            BusinessLine businessLine =
                    BusinessLine.valueOf(businessLineText.trim().toUpperCase(Locale.ROOT));
            Region region = Region.valueOf(regionText.trim().toUpperCase(Locale.ROOT));
            Common common = new Common(
                    event.eventKey(),
                    action,
                    event.businessDate(),
                    event.status(),
                    null,
                    event.lastModified(),
                    field(event, "comment", context));
            SignMandatory mandatory = new SignMandatory(
                    ControlType.SIGN_OFF,
                    field(event, "signOffGroup", context),
                    businessLine,
                    field(event, "ownerUid", context),
                    field(event, "ownerName", context),
                    region,
                    null,
                    null);
            return new EnvelopeRecord(common, mandatory, Map.of());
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
