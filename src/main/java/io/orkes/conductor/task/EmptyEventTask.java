package io.orkes.conductor.task;

import org.json.JSONObject;

public class EmptyEventTask {

    public static JSONObject createEmptyEventTask(String name) {
        return new JSONObject()
                .put("name", "event " + name)
                .put("taskReferenceName", "event " + name + "_ref")
                .put("type", "EVENT")
                .put("sink", "update with kafka value")
                .put("inputParameters", new JSONObject()
                        .put("_schema", "update with _schema value")
                        .put("update with key used inside schema", "${workflow.workflowId}"));
    }

}