package io.orkes.conductor.handler.tasks;

import java.util.Map;

import org.json.JSONObject;

import io.orkes.conductor.handler.TaskHandler;

public class RecieveTaskHandler implements TaskHandler {
  @Override
  public JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails) {

    return new JSONObject()
        .put("name", taskDetails.get("TaskName"))
        .put("taskReferenceName", taskReferenceName + "_ref")
        .put("type", "WAIT");
  }
}
