package io.orkes.conductor.task;

import org.json.JSONObject;

import java.time.Duration;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;

public class StartEvent {

    public static JSONObject createTimerStartEvent(String id, String name, String originalTimeStr, String timeZone) {
        ZonedDateTime originalTime = null;
            originalTime = ZonedDateTime.parse(originalTimeStr);

        ZoneId currentZone = ZoneId.systemDefault();
        ZonedDateTime convertedTime = originalTime.withZoneSameInstant(currentZone);
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm 'GMT'XXX");
        String[] timeZoneParts = timeZone.split(":");
        int hoursOffset = Integer.parseInt(timeZoneParts[0]);
        int minutesOffset = Integer.parseInt(timeZoneParts[1]);

        // Create a Duration object with the parsed time zone values
        Duration offsetDuration = Duration.ofHours(hoursOffset).plusMinutes(minutesOffset);

        // Subtract the time zone offset from the original time (convertedTime)
        ZonedDateTime updatedTime = convertedTime.minus(offsetDuration);

        // Format the updated time to the desired format
        String updatedTimeStr = updatedTime.format(formatter);

        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("type", "WAIT")
                .put("inputParameters", new JSONObject().put("until", updatedTimeStr));
    }


    public static JSONObject createMessageStartEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("type", "WAIT");
    }

    public static JSONObject createConditionalStartEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("type", "WAIT");
    }

    public static JSONObject createSignalStartEvent(String id, String name, String eventName) {
        return new JSONObject()
                .put("name", name+"_"+eventName)
                .put("taskReferenceName", id + "_ref")
                .put("type", "WAIT")
                .put("inputParameters", new JSONObject());
    }

    public static JSONObject createInlineStartEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "inline_ref")
                .put("type", "INLINE")
                .put("inputParameters", new JSONObject()
                        .put("expression", "")
                        .put("evaluatorType", "graaljs")
                );
    }
}
