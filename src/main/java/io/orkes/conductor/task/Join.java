package io.orkes.conductor.task;

import org.json.JSONArray;
import org.json.JSONObject;

import java.util.List;

public class Join {
    public static JSONObject createJoin(String id, List<String> joinOnList) {
        JSONObject jsonObject = new JSONObject()
                .put("name", "join")
                .put("taskReferenceName", "join_ref_" + id)
                .put("inputParameters", new JSONObject())
                .put("type", "JOIN")
                .put("joinOn", new JSONArray())
                .put("optional", false)
                .put("asyncComplete", false);
        for (String item : joinOnList) {
            jsonObject.getJSONArray("joinOn").put(item);
        }
        return jsonObject;
    }
}
