package io.orkes.conductor.handler;

import java.util.Map;

import org.json.JSONObject;

public interface TaskHandler {
  JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails);
}
