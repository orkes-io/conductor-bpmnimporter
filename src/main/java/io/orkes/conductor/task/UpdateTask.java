package io.orkes.conductor.task;

import org.json.JSONArray;
import org.json.JSONObject;

public class UpdateTask {
    public static JSONObject createUpdateTask(String id, String name) {
        return new JSONObject()
                .put("name", "update_task_"+name)
                .put("taskReferenceName", name+"update_task_ref")
                .put("inputParameters", new JSONObject()
                        .put("taskStatus", "COMPLETED")
                        .put("mergeOutput", false)
                        .put("workflowId", "${workflow.workflowId}")
                        .put("taskRefName", id+"update_ref")
                )
                .put("type", "UPDATE_TASK")
                .put("decisionCases", new JSONObject())
                .put("defaultCase", new JSONArray())
                .put("forkTasks", new JSONArray())
                .put("startDelay", 0)
                .put("joinOn", new JSONArray())
                .put("optional", false)
                .put("defaultExclusiveJoinTask", new JSONArray())
                .put("asyncComplete", false)
                .put("loopOver", new JSONArray())
                .put("onStateChange", new JSONObject())
                .put("permissive", false);
    }

    public static JSONObject createWaitTaskForUpdate(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "update_ref")
                .put("type", "WAIT");
    }
}
