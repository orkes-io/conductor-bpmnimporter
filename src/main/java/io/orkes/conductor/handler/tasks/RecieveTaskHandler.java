package io.orkes.conductor.handler.tasks;

import io.orkes.conductor.handler.TaskHandler;
import org.json.JSONObject;

import java.util.Map;

public class RecieveTaskHandler implements TaskHandler {
    @Override
    public JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails) {

        return new JSONObject()
                .put("name", taskDetails.get("TaskName"))
                .put("taskReferenceName", taskReferenceName + "_ref")
                .put("type", "WAIT");
    }
}
