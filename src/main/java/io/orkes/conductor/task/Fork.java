package io.orkes.conductor.task;

import org.json.JSONArray;
import org.json.JSONObject;

public class Fork {

    public static JSONObject createFork(String id, String name) {
        if(name.isEmpty()){
            name = "fork";
        }
        return new JSONObject().put("name", name)
                .put("taskReferenceName", "fork_" + id + "_ref")
                .put("inputParameters", new JSONObject())
                .put("type", "FORK_JOIN")
                .put("defaultCase", new JSONArray())
                .put("forkTasks", new JSONArray());
    }

    public static JSONObject generateForkWithNestedForkTasks(
            JSONObject forkJsonObjectBoundary,
            JSONObject conditionalBoundaryNonInterruptingSwitch,
            JSONObject forkTask) {

        // Clone the original fork structure
        JSONObject finalForkStructure = new JSONObject(forkJsonObjectBoundary.toString());

        // Extract forkTasks array from the forkJsonObjectBoundary
        JSONArray forkTasksArray = finalForkStructure.getJSONArray("forkTasks");

        // Add the SWITCH case as a nested array
        JSONArray switchTaskArray = new JSONArray();
        switchTaskArray.put(conditionalBoundaryNonInterruptingSwitch);
        forkTasksArray.put(switchTaskArray);

        // Add the FORK tasks as another nested array
        JSONArray forkTaskArray = new JSONArray();
        if (forkTask.has("defaultCase")) {
            JSONArray defaultCaseTasks = forkTask.getJSONArray("defaultCase");
            for (int i = 0; i < defaultCaseTasks.length(); i++) {
                forkTaskArray.put(defaultCaseTasks.getJSONObject(i));
            }
        }
        forkTasksArray.put(forkTaskArray);

        return finalForkStructure;
    }
}
