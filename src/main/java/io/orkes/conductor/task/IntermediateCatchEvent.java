package io.orkes.conductor.task;

import java.nio.file.Path;
import java.time.Duration;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Collections;
import java.util.Set;

import org.json.JSONArray;
import org.json.JSONObject;

import io.orkes.conductor.exceptionhandle.exception.TimerException;
import io.orkes.conductor.model.BPMNElement;
import io.orkes.conductor.model.GatewaysDTO;
import io.orkes.conductor.service.SubProcessService;

public class IntermediateCatchEvent {
  public static JSONObject getIntermediateCatchEvent(
      BPMNElement element,
      Set<String> addedElementChecking,
      String timeZone,
      Set<String> messageFlows) {
    return switch (element.getSubType()) {
      case "error" -> createErrorIntermediateCatchEvent(element.getId(), element.getName());
      case "message" -> createMessageIntermediateCatchEvent(element.getId(), element.getName());
      case "escalation" ->
          createEscalationIntermediateCatchEvent(element.getId(), element.getName());
      case "signal" ->
          createSignalIntermediateCatchEvent(
              element.getId(), element.getName(), element.getEventName());
      case "compensate" ->
          createCompensateIntermediateCatchEvent(element.getId(), element.getName());
      case "link" -> createLinkIntermediateCatchEvent(element.getId(), element.getName());
      case "conditional" ->
          createIntermediateConditionalEvent(element, addedElementChecking, messageFlows);
      case "timer" ->
          createTimerIntermediateCatchEvent(
              element.getId(),
              element.getName(),
              element.getTimeDuration(),
              timeZone,
              element.getTimeType());
      default -> createIntermediateCatchEvent(element.getId(), element.getName());
    };
  }

  public static JSONObject createTimerIntermediateCatchEvent(
      String id, String name, String originalTimeStr, String timeZone, String timerType) {

    if (timerType.equals("timeDate")) {
      ZonedDateTime originalTime = null;
      if (originalTimeStr == null) {
        throw new TimerException("Time is not present for Timer IntermediateCatchEvent");
      }
      try {
        originalTime = ZonedDateTime.parse(originalTimeStr);
      } catch (DateTimeParseException e) {
        throw new TimerException("Time is not in the supported format (yyyy-MM-ddTHH:mm:ssZ)");
      }

      ZoneId currentZone = ZoneId.systemDefault();
      ZonedDateTime convertedTime = originalTime.withZoneSameInstant(currentZone);

      // Convert to desired format
      DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm 'GMT'XXX");
      String newTimeStr = convertedTime.format(formatter);
      // Parse the timeZone (e.g., "05:30") to extract hours and minutes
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
    } else if (timerType.equals("timeDuration")) {
      return new JSONObject()
          .put("name", name)
          .put("taskReferenceName", id + "_ref")
          .put("type", "WAIT")
          .put("inputParameters", new JSONObject().put("duration", originalTimeStr));
    } else {
      return new JSONObject();
    }
  }

  private static JSONObject createIntermediateCatchEvent(String id, String name) {
    return new JSONObject()
        .put("name", name)
        .put("taskReferenceName", id + "_ref")
        .put("type", "WAIT");
  }

  private static JSONObject createEscalationIntermediateCatchEvent(String id, String name) {
    return null;
  }

  private static JSONObject createSignalIntermediateCatchEvent(
      String id, String name, String eventName) {
    return new JSONObject()
        .put("name", name + "_" + eventName)
        .put("taskReferenceName", id + "_ref")
        .put("type", "WAIT")
        .put("inputParameters", new JSONObject());
  }

  private static JSONObject createCompensateIntermediateCatchEvent(String id, String name) {
    return new JSONObject()
        .put("name", name)
        .put("taskReferenceName", id + "_ref")
        .put("inputParameters", new JSONObject()) // Empty JSON object
        .put("type", "SUB_WORKFLOW")
        .put("decisionCases", new JSONObject()) // Empty JSON object
        .put("defaultCase", new JSONArray()) // Empty JSON array
        .put("forkTasks", new JSONArray()) // Empty JSON array
        .put("startDelay", 0)
        .put("subWorkflowParam", new JSONObject())
        .put("joinOn", new JSONArray()) // Empty JSON array
        .put("optional", false)
        .put("defaultExclusiveJoinTask", new JSONArray()) // Empty JSON array
        .put("asyncComplete", false)
        .put("loopOver", new JSONArray()) // Empty JSON array
        .put("onStateChange", new JSONObject()) // Empty JSON object
        .put("permissive", false);
  }

  private static JSONObject createLinkIntermediateCatchEvent(String id, String name) {
    return new JSONObject()
        .put("name", name)
        .put("taskReferenceName", id + "_link_intermediate_catch")
        .put("type", "SIMPLE");
  }

  private static JSONObject createMessageIntermediateCatchEvent(String id, String name) {
    return new JSONObject()
        .put("name", name)
        .put("taskReferenceName", id + "_ref")
        .put("type", "WAIT");
  }

  private static JSONObject createErrorIntermediateCatchEvent(String id, String name) {
    return new JSONObject()
        .put("name", name)
        .put("taskReferenceName", id + "_ref")
        .put("type", "WAIT");
  }

  private static JSONObject createIntermediateConditionalEvent(
      BPMNElement element, Set<String> addedElementChecking, Set<String> messageFlows) {
    JSONObject switchCaseJsonObject =
        SwitchCase.createSwitchCase(element.getId(), element.getName());
    for (BPMNElement outgoing : element.getOutgoingElements()) {
      Path folderPath = null;
      GatewaysDTO gatewaysDTO =
          SubProcessService.countTasksInPath(
              outgoing,
              addedElementChecking,
              folderPath,
              false,
              Collections.emptyMap(),
              messageFlows,
              false);
      switchCaseJsonObject
          .getJSONObject("decisionCases")
          .put(element.getCondition(), gatewaysDTO.getJsonArray());
    }
    return switchCaseJsonObject;
  }
}
