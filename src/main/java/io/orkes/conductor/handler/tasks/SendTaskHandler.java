package io.orkes.conductor.handler.tasks;

import io.orkes.conductor.handler.TaskHandler;
import org.json.JSONObject;

import java.util.Map;

public class SendTaskHandler implements TaskHandler {
    @Override
    public JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails) {
        JSONObject inputParameters = new JSONObject()
                .put("uri", "https://orkes-api-tester.orkesconductor.com/api")
                .put("method", "GET")
                .put("accept", "application/json")
                .put("contentType", "application/json")
                .put("encode", true);

        return new JSONObject()
                .put("name", taskDetails.get("TaskName"))
                .put("taskReferenceName", taskReferenceName + "_ref")
                .put("type", "HTTP")
                .put("inputParameters", inputParameters);
    }
}
