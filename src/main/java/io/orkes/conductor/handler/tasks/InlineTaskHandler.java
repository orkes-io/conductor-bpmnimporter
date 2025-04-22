package io.orkes.conductor.handler.tasks;

import io.orkes.conductor.handler.TaskHandler;
import org.json.JSONObject;

import java.util.HashMap;
import java.util.Map;

public class InlineTaskHandler implements TaskHandler {
    @Override
    public JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails) {
        String expression = (String) taskDetails.get("script");

        // If expression is not provided, set a default value or throw an exception
        if (expression == null || expression.isEmpty()) {
            expression = "(function () {\n  return $.value1 + $.value2;\n})();"; // Default expression
        }
        Map<String, Object> inputParameters = new HashMap<>();
        inputParameters.put("expression", expression);
        inputParameters.put("evaluatorType", "graaljs");
        inputParameters.put("value1", "");
        inputParameters.put("value2","");
        // Build and return the task JSON
        return new JSONObject()
                .put("name", taskDetails.get("TaskName")) // Task name from details
                .put("taskReferenceName", taskReferenceName + "_ref") // Appending _ref for reference name
                .put("type", "INLINE") // Task type
                .put("inputParameters", inputParameters);
    }
}
