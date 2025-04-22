package io.orkes.conductor.task;

import io.orkes.conductor.model.BPMNElement;
import org.json.JSONArray;
import org.json.JSONObject;

public class DynamicFork {

    public static JSONObject createDynamicFork(BPMNElement element, JSONObject dynamicResult) {
        // Extract dynamicTasks and dynamicTasksInput from the result
        JSONArray dynamicTasks = dynamicResult.getJSONArray("dynamicTasks");
        JSONObject dynamicTasksInput = dynamicResult.getJSONObject("dynamicTasksInput");

        // Build the fork_join_dynamic task with extracted values
        return new JSONObject()
                .put("name", "fork_join_dynamic")
                .put("taskReferenceName", "fork_join_dynamic_" + element.getId() + "_ref")
                .put("inputParameters", new JSONObject()
                        .put("dynamicTasks", dynamicTasks)
                        .put("dynamicTasksInput", dynamicTasksInput))
                .put("type", "FORK_JOIN_DYNAMIC")
                .put("dynamicForkTasksParam", "dynamicTasks")
                .put("dynamicForkTasksInputParamName", "dynamicTasksInput")
                .put("startDelay", 0)
                .put("optional", false)
                .put("asyncComplete", false);
    }

}
