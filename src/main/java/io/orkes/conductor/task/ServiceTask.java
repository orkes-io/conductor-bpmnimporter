package io.orkes.conductor.task;

import org.json.JSONObject;

public class ServiceTask {

    public static JSONObject createSetVariableTask(String taskReferenceName, JSONObject variables) {
        return new JSONObject()
                .put("name", "set_variable")
                .put("taskReferenceName", taskReferenceName)
                .put("inputParameters", variables)
                .put("type", "SET_VARIABLE");
    }

}
