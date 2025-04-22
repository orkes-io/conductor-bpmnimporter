package io.orkes.conductor.handler;

import org.json.JSONObject;

import java.util.Map;

public interface TaskHandler {
    JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails);

}
