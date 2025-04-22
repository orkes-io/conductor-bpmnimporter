package io.orkes.conductor.task;

import org.json.JSONArray;
import org.json.JSONObject;

public class Task {
    public static JSONObject createTask(String id, String name){
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("type", "SIMPLE");
    }
    public static JSONObject createHttpTask(String id, String name, String url, String method){
        if(url==null && method==null){
            return new JSONObject()
                    .put("name", name)
                    .put("taskReferenceName", "http_ref_"+id)
                    .put("type", "HTTP")
                    .put("inputParameters", new JSONObject()
                            .put("uri", "https://sample.com/api")
                            .put("method", "GET")
                            .put("accept", "application/json")
                            .put("contentType", "application/json")
                            .put("encode", true)
                    );
        } else {
            return new JSONObject()
                    .put("name", name)
                    .put("taskReferenceName", "http_ref_"+id)
                    .put("type", "HTTP")
                    .put("inputParameters", new JSONObject()
                            .put("uri", url)
                            .put("method", method)
                            .put("accept", "application/json")
                            .put("contentType", "application/json")
                            .put("encode", true)
                    );
        }

    }
    public static JSONObject createWaitTask(String id, String name){
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_ref")
                .put("type", "WAIT")
                .put("inputParameters", new JSONObject())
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

    public static JSONObject createWaitTaskWithInputParameter(String id) {

        return new JSONObject()
                .put("name", id)
                .put("taskReferenceName","wait_"+ id + "_ref")
                .put("type", "WAIT")
                .put("inputParameters", new JSONObject()
                        .put("eventType", "")
                )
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

    public static JSONObject createWaitTaskWithOptional(String id) {

        return new JSONObject()
                .put("name", id)
                .put("taskReferenceName","wait_"+ id + "_ref")
                .put("type", "WAIT")
                .put("inputParameters", new JSONObject()
                )
                .put("decisionCases", new JSONObject())
                .put("defaultCase", new JSONArray())
                .put("forkTasks", new JSONArray())
                .put("startDelay", 0)
                .put("joinOn", new JSONArray())
                .put("optional", true)
                .put("defaultExclusiveJoinTask", new JSONArray())
                .put("asyncComplete", false)
                .put("loopOver", new JSONArray())
                .put("onStateChange", new JSONObject())
                .put("permissive", false);
    }
}
