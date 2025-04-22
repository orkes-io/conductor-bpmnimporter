package io.orkes.conductor.task;

import org.json.JSONArray;
import org.json.JSONObject;

public class SubProcess {

    public static JSONObject createSubProcess(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("inputParameters", new JSONObject())
                .put("type", "SUB_WORKFLOW")
                .put("decisionCases", new JSONObject())
                .put("defaultCase", new JSONArray())
                .put("forkTasks", new JSONArray())
                .put("startDelay", 0)
                .put("subWorkflowParam", new JSONObject()
                        .put("name", "")
                        .put("version", 1))
                .put("joinOn", new JSONArray())
                .put("optional", false)
                .put("defaultExclusiveJoinTask", new JSONArray())
                .put("asyncComplete", false)
                .put("loopOver", new JSONArray())
                .put("onStateChange", new JSONObject())
                .put("permissive", false);
    }

    public static JSONObject createCallActivity(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("inputParameters", new JSONObject())
                .put("type", "SUB_WORKFLOW")
                .put("decisionCases", new JSONObject())
                .put("defaultCase", new JSONArray())
                .put("forkTasks", new JSONArray())
                .put("startDelay", 0)
                .put("subWorkflowParam", new JSONObject()
                        .put("name", "")
                        .put("version", 1))
                .put("joinOn", new JSONArray())
                .put("optional", false)
                .put("defaultExclusiveJoinTask", new JSONArray())
                .put("asyncComplete", false)
                .put("loopOver", new JSONArray())
                .put("onStateChange", new JSONObject())
                .put("permissive", false);
    }
}
