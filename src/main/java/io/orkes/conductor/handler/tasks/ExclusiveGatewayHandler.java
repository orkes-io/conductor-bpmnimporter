package io.orkes.conductor.handler.tasks;

import io.orkes.conductor.common.HelperUtil;
import io.orkes.conductor.handler.TaskHandler;
import org.json.JSONArray;
import org.json.JSONObject;

import java.util.Map;

public class ExclusiveGatewayHandler implements TaskHandler {

    @Override
    public JSONObject createTask(String taskReferenceName, Map<String, Object> taskDetails) {
        JSONObject switchTask = new JSONObject();
        if (taskDetails.get("taskName")!=null){
       switchTask.put("name", HelperUtil.cleanName((String) taskDetails.get("taskName")));
            switchTask.put("taskReferenceName","switch_ref_"+taskReferenceName);
            switchTask.put("type","SWITCH");
            switchTask.put("decisionCases", taskDetails.get("decision case"));
            switchTask.put("defaultCase", new JSONArray());
            switchTask.put("expression", "switchCaseValue"); // Expression for evaluation
            switchTask.put("evaluatorType", "value-param");
        }
        return switchTask;
    }
}
