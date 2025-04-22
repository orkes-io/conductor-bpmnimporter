package io.orkes.conductor.task;

import org.json.JSONArray;
import org.json.JSONObject;

public class EndEvent {

    public static JSONObject createEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("type", "SIMPLE");
    }

    public static JSONObject createBoundaryEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("type", "WAIT");
    }

    public static JSONObject createMessageEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", "event_"+name)
                .put("taskReferenceName", "event_"+name+ "_ref")
                .put("type", "EVENT")
                .put("sink", "update with kafka value")
                .put("inputParameters", new JSONObject()
                        .put("_schema", "update with _schema value")
                        .put("update with key used inside schema", "${workflow.workflowId}"));
    }

    public static JSONObject createEscalationEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("inputParameters", new JSONObject()
                        .put("terminationStatus", "COMPLETED")
                )
                .put("type", "TERMINATE")
                .put("startDelay", 0)
                .put("optional", false);
    }

    public static JSONObject createSignalEndEvent(String id, String name, String eventName) {
        return new JSONObject()
                .put("name", "event_" + name + "_" + eventName)
                .put("taskReferenceName", "event_" + name + "_ref")
                .put("type", "EVENT")
                .put("sink", "update with kafka value")
                .put("inputParameters", new JSONObject()
                        .put("_schema", "update with _schema value")
                        .put("update with key used inside schema", "${workflow.workflowId}"));
    }

    public static JSONObject waitForSignalMessageToTrigger(String id, String name, String eventName) {
        return new JSONObject()
                .put("name", "wait_" + name + "_" + eventName)
                .put("taskReferenceName", id + "name_wait_ref")
                .put("type", "WAIT")
                .put("inputParameters", new JSONObject().put("duration", "20 seconds"));
    }

    public static JSONObject createCompensateEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("type", "SIMPLE");
    }

    public static JSONObject createTerminateEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("inputParameters", new JSONObject()
                        .put("terminationStatus", "COMPLETED")
                )
                .put("type", "TERMINATE")
                .put("startDelay", 0)
                .put("optional", false);
    }

    public static JSONObject createErrorEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("inputParameters", new JSONObject()
                        .put("terminationStatus", "COMPLETED")
                )
                .put("type", "TERMINATE")
                .put("startDelay", 0)
                .put("optional", false);
    }

    public static JSONObject createDefaultEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("inputParameters", new JSONObject()
                        .put("terminationStatus", "COMPLETED")
                )
                .put("type", "TERMINATE")
                .put("startDelay", 0)
                .put("optional", false);
    }

    public static JSONObject createCancelEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", "terminate_ref_" + id)
                .put("inputParameters", new JSONObject()
                        .put("terminationStatus", "FAILED")
                        .put("terminationReason", "Workflow terminated due to an error")
                        .put("workflowOutput", new JSONObject()
                                .put("status", "failed")
                        )
                )
                .put("type", "TERMINATE")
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

    public static JSONObject createInlineEndEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "inline_ref")
                .put("type", "INLINE")
                .put("inputParameters", new JSONObject()
                        .put("expression", "")
                        .put("evaluatorType", "graaljs")
                );
    }

}
