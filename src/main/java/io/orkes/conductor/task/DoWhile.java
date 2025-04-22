package io.orkes.conductor.task;

import org.json.JSONArray;
import org.json.JSONObject;

public class DoWhile {
    public static JSONObject createDoWhile(String id, String name) {
        return  new JSONObject()
                .put("name", "do_while_"+name)
                .put("taskReferenceName", "do_while_ref_"+id)
                .put("inputParameters", new JSONObject()
                        .put("value", "${workflow.variables.exitLoop}")
                )
                .put("type", "DO_WHILE")
                .put("decisionCases", new JSONObject())
                .put("defaultCase", new JSONArray())
                .put("forkTasks", new JSONArray())
                .put("startDelay", 0)
                .put("joinOn", new JSONArray())
                .put("optional", false)
                .put("defaultExclusiveJoinTask", new JSONArray())
                .put("asyncComplete", false)
                .put("loopCondition", "\n(function () { return $.value !== 'exit'; })();\n")
                .put("loopOver", new JSONArray())
                .put("evaluatorType", "graaljs")
                .put("onStateChange", new JSONObject())
                .put("permissive", false);
    }
}