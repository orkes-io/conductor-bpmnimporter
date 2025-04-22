package io.orkes.conductor.task;

import org.json.JSONArray;
import org.json.JSONObject;

public class Common {

    public static JSONObject createIntialCode(String filename) {
        return new JSONObject()
                .put("createTime", System.currentTimeMillis())
                .put("updateTime", 0)
                .put("name", filename.substring(0, filename.lastIndexOf('.')))
                .put("description", filename)
                .put("version", 1)
                .put("tasks", new JSONArray())
                .put("inputParameters", new JSONArray())
                .put("outputParameters", new JSONObject())
                .put("failureWorkflow", "")
                .put("schemaVersion", 2)
                .put("restartable", true)
                .put("workflowStatusListenerEnabled", false)
                .put("ownerEmail", "abdul.fahad@innovaturelabs.com")
                .put("timeoutPolicy", "ALERT_ONLY")
                .put("timeoutSeconds", 0)
                .put("variables", new JSONObject());
    }

}

