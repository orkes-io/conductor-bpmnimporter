package io.orkes.conductor.task;

import org.json.JSONObject;

public class EmptyEventTask {
  public static JSONObject createEmptyEventTask(String name) {
    return new JSONObject()
        .put("name", "event " + name)
        .put("taskReferenceName", "event " + name + "_ref")
        .put("type", "EVENT")
        .put("sink", "sqs:internal_event_name")
        .put("inputParameters", new JSONObject());
  }
}
