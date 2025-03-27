package io.orkes.conductor.handler.tasks;

import java.util.Map;

import org.json.JSONArray;
import org.json.JSONObject;

import io.orkes.conductor.handler.TaskHandler;

public class BusinessTaskHandler implements TaskHandler {
  @Override
  public JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails) {
    // Create the main JSONObject for the task
    JSONObject taskJson =
        new JSONObject()
            .put(
                "name",
                taskDetails.get("TaskName")) // Appending taskReferenceName to "business_rule"
            .put(
                "taskReferenceName",
                "business_rule_ref_"
                    + taskReferenceName) // Appending "_ref" to the taskReferenceName
            .put("type", "BUSINESS_RULE"); // Task type is hardcoded as "BUSINESS_RULE"

    // Create the inputParameters JSONObject
    JSONObject inputParameters =
        new JSONObject()
            .put("ruleFileLocation", "")
            .put("executionStrategy", "")
            .put("inputColumns", new JSONObject()) // Empty object for inputColumns
            .put("outputColumns", new JSONArray()); // Empty array for outputColumns

    // Add inputParameters to the main taskJson
    taskJson.put("inputParameters", inputParameters);

    return taskJson;
  }
}
