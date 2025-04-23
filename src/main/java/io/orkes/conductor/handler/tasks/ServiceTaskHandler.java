package io.orkes.conductor.handler.tasks;

import java.util.Map;

import org.json.JSONObject;

import io.orkes.conductor.handler.TaskHandler;

public class ServiceTaskHandler implements TaskHandler {
  @Override
  public JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails) {
    return new JSONObject()
        .put("name", taskDetails.get("TaskName")) // Task name is hardcoded as "simple"
        .put(
            "taskReferenceName",
            taskReferenceName + "_ref") // Appending "_ref" to the task reference name
        .put("type", "SIMPLE"); // Task type is hardcoded as "SIMPLE"
  }
}
