package io.orkes.conductor.handler.tasks;

import io.orkes.conductor.handler.TaskHandler;
import org.json.JSONObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

public class ManualTaskHandler implements TaskHandler {
    @Override
    public JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails) {

        Map<String, Object> humanTaskDefinition = new HashMap<>();
        humanTaskDefinition.put("assignmentCompletionStrategy", "LEAVE_OPEN");
        humanTaskDefinition.put("assignments",new ArrayList<>());// Empty list for now; populate as needed

        Map<String, Object> inputParameters = new HashMap<>();
        inputParameters.put("__humanTaskDefinition", humanTaskDefinition);

        // Build and return the task JSON
        return new JSONObject()
                .put("name", taskDetails.get("TaskName")) // Task name from details
                .put("taskReferenceName", taskReferenceName + "_ref") // Appending _ref for reference name
                .put("type", "HUMAN") // Task type
                .put("inputParameters", inputParameters); // Input
    }

}
