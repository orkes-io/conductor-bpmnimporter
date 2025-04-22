package io.orkes.conductor.task;

import io.orkes.conductor.common.HelperUtil;
import io.orkes.conductor.handler.TaskHandler;
import io.orkes.conductor.handler.TaskHandlerFactory;
import io.orkes.conductor.model.BPMNElement;
import org.json.JSONArray;
import org.json.JSONObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class SwitchCase {
    public static JSONObject createSwitchCase(String id, String name) {
        if(name.isEmpty()){
            name = "switch_" + id;
        }
        return new JSONObject().put("name", name)
                .put("taskReferenceName", "switch_ref_" + id)
                .put("inputParameters", new JSONObject().put("switchCaseValue", ""))
                .put("type", "SWITCH")
                .put("decisionCases", new JSONObject())
                .put("defaultCase", new JSONArray())
                .put("evaluatorType", "value-param")
                .put("expression", "switchCaseValue");
    }

    public static Map<String, List<JSONObject>> createDecisionCase(BPMNElement element) {
        Map<String, List<JSONObject>> decisionCases = new HashMap<>();
        for (Map<String, Object> decision : element.getDecisionCases()) {
            String condition = (String) decision.get("condition");
            String cleanCondition = HelperUtil.cleanCondition(condition);
            String taskId = (String) decision.get("TaskId");
            BPMNElement matchingTask = findOutgoingTaskById(element.getOutgoingElements(), taskId);
            if (matchingTask != null) {
                List<BPMNElement> tasks = collectOutgoingTasks(matchingTask);
                List<JSONObject> taskJsonList = new ArrayList<>();
                boolean skipRemainingTasks = false; // Flag to skip tasks after "Join"
                for (BPMNElement task : tasks) {
                    if (skipRemainingTasks) {
                        break; // Exit the loop if "Join" is encountered
                    }

                    if ("Join".equals(task.getName()) || "exclusiveGateway".equals(task.getType())) {
                        skipRemainingTasks = true; // Set the flag to true when encountering "Join"
                        continue; // Skip processing this task
                    }

                    TaskHandler handler = TaskHandlerFactory.getTaskHandler(task.getType());
                    Map<String, Object> taskDetails = new HashMap<>();
                    taskDetails.put("TaskName", task.getName());
                    if (handler != null) {
                        JSONObject taskJson = handler.createTask(task.getId(), taskDetails);
                        taskJsonList.add(taskJson);
                    }
                }
                decisionCases.put(cleanCondition, taskJsonList);
            }
        }
        return decisionCases;
    }

    public static JSONObject createExclusiveGateWaySwitchCase(String id, String expression, Map<String, List<JSONObject>> decisionCaseMap, String taskReference, String evaluatorType) {
        return new JSONObject().put("name", "switch_" + id)
                .put("taskReferenceName", "switch_ref_" + id)
                .put("inputParameters", new JSONObject().put("switchCaseValue", taskReference))
                .put("type", "SWITCH")
                .put("decisionCases", decisionCaseMap)
                .put("defaultCase", new JSONArray())
                .put("evaluatorType", evaluatorType)
                .put("expression", expression);
    }

    public static JSONObject generateDecisionCaseBoundarySwitchCase(BPMNElement element, JSONObject interuptingConditionalBoundary) {
        JSONObject decisionCasesJson = new JSONObject();
        JSONArray decisionCaseArray = new JSONArray();
        JSONArray outgoingElements = interuptingConditionalBoundary.getJSONArray("outgoingElements");
        for (int i = 0; i < outgoingElements.length(); i++) {
            JSONObject outgoingElement = outgoingElements.getJSONObject(i);
            String taskName = outgoingElement.getString("name");
            String taskType = outgoingElement.getString("type");
            String taskId = outgoingElement.getString("id");
            Map<String, Object> taskDetails = new HashMap<>();
            taskDetails.put("TaskName", outgoingElement.getString("name"));
            TaskHandler taskHandler = TaskHandlerFactory.getTaskHandler(taskType);
            if (taskHandler != null) {
                JSONObject taskJson = taskHandler.createTask(taskId, taskDetails);
                decisionCaseArray.put(taskJson);
            }
            if (outgoingElement.has("nested")) {
                JSONArray nestedElements = outgoingElement.getJSONArray("nested");
                for (int j = 0; j < nestedElements.length(); j++) {
                    JSONObject nestedElement = nestedElements.getJSONObject(j);
                    String nestedTaskName = nestedElement.getString("name");
                    String nestedTaskId = nestedElement.getString("id");
                    String nestedTaskType = nestedElement.getString("type");
                    Map<String, Object> nestedtaskDetails = new HashMap<>();
                    nestedtaskDetails.put("TaskName", nestedTaskName);
                    TaskHandler nestedTaskHandler = TaskHandlerFactory.getTaskHandler(nestedTaskType);
                    if (nestedTaskHandler != null) {
                        JSONObject nestedTaskJson = nestedTaskHandler.createTask(nestedTaskId, nestedtaskDetails);
                        decisionCaseArray.put(nestedTaskJson);
                    }
                }
            }
        }

        decisionCasesJson.put(HelperUtil.cleanCondition(element.getCondition()), decisionCaseArray);
        return decisionCasesJson;
    }

    public static JSONObject createErrorBoundarySwitchCase(String id, String lastTaskRefName) {
        return new JSONObject()
                .put("name", "switch_" + id)
                .put("taskReferenceName", "switch_ref_" + id)
                .put("inputParameters",
                        new JSONObject().put("switchCaseValue", "${" + lastTaskRefName+"_ref" + ".output}"))
                .put("type", "SWITCH")
                .put("decisionCases", new JSONObject())
                .put("defaultCase", new JSONArray())
                .put("evaluatorType", "value-param")
                .put("expression", "switchCaseValue");
    }
    public static JSONObject createCompensationBoundarySwitchCase(String id, String lastTaskRefName) {
        return new JSONObject()
                .put("name", "switch_" + id)
                .put("taskReferenceName", "switch_ref_" + id)
                .put("inputParameters",
                        new JSONObject().put("switchCaseValue", "${workflow.input."+ lastTaskRefName+"}"))
                .put("type", "SWITCH")
                .put("decisionCases", new JSONObject())
                .put("defaultCase", new JSONArray())
                .put("evaluatorType", "value-param")
                .put("expression", "switchCaseValue");
    }


    public static JSONObject generateDefaultCase(List<Map<String, String>> attachedToRef) {
        JSONObject defaultCaseJson = new JSONObject();
        JSONArray defaultTasksArray = new JSONArray(); // Array to hold multiple default tasks
        for (Map<String, String> taskDetails : attachedToRef) {
            String taskName = taskDetails.get("Taskname");
            if (taskName.isEmpty()) {
                taskName = "defaultTaskName";
            }
            String taskType = taskDetails.get("type");
            String taskReferenceName = taskDetails.get("id");

            // Obtain the appropriate task handler based on the task type
            TaskHandler taskHandler = TaskHandlerFactory.getTaskHandler(taskType);

            if (taskHandler != null) {
                Map<String, Object> defaultTaskData = new HashMap<>();
                defaultTaskData.put("TaskName", taskName);

                // Use the task handler to create the task JSON
                JSONObject taskJson = taskHandler.createTask(taskReferenceName, defaultTaskData);
                defaultTasksArray.put(taskJson); // Add to the array
            } else {
                System.out.println("No TaskHandler found for task type: " + taskType);
            }
        }

        defaultCaseJson.put("defaultCase", defaultTasksArray); // Add the array to the defaultCase key
        return defaultCaseJson;
    }

    public static JSONObject generateConditionalBoundarySwitch(JSONObject jsonObject, JSONObject defaultCase, BPMNElement element) {
        JSONObject switchTask = new JSONObject();
        switchTask.put("name", HelperUtil.cleanName(element.getName()));
        switchTask.put("taskReferenceName", "simple_ref_" + element.getId());
        switchTask.put("type", "SWITCH");
        switchTask.put("decisionCases", jsonObject);
        if (defaultCase.has("defaultCase")) {
            switchTask.put("defaultCase", defaultCase.getJSONArray("defaultCase"));
        }
        switchTask.put("expression", "switchCaseValue"); // Expression for evaluation
        switchTask.put("evaluatorType", "value-param");
        return switchTask;
    }

    private static BPMNElement findOutgoingTaskById(List<BPMNElement> elements, String taskId) {

        for (BPMNElement element : elements) {
            if (element.getId().equals(taskId)) {
                return element;
            }
        }
        return null;
    }

    private static List<BPMNElement> collectOutgoingTasks(BPMNElement element) {
        List<BPMNElement> tasks = new ArrayList<>();
        tasks.add(element);

        if (element.getOutgoingElements() != null) {
            for (BPMNElement outgoing : element.getOutgoingElements()) {
                tasks.addAll(collectOutgoingTasks(outgoing));
            }
        }
        return tasks;
    }

    public static JSONObject generateDecisionCaseBoundaryErrorSwitchCase(BPMNElement element, JSONObject interuptingerrorBoundary) {

        JSONObject decisionCasesJson = new JSONObject();
        JSONArray decisionCaseArray = new JSONArray();
        JSONArray outgoingElements = interuptingerrorBoundary.getJSONArray("outgoingElements");
        for (int i = 0; i < outgoingElements.length(); i++) {
            JSONObject outgoingElement = outgoingElements.getJSONObject(i);
            String taskName = outgoingElement.getString("name");
            String taskType = outgoingElement.getString("type");
            String taskId = outgoingElement.getString("id");
            Map<String, Object> taskDetails = new HashMap<>();
            taskDetails.put("TaskName", outgoingElement.getString("name"));
            TaskHandler taskHandler = TaskHandlerFactory.getTaskHandler(taskType);
            if (taskHandler != null) {
                JSONObject taskJson = taskHandler.createTask(taskId, taskDetails);
                decisionCaseArray.put(taskJson);
            }
            if (outgoingElement.has("nested")) {
                JSONArray nestedElements = outgoingElement.getJSONArray("nested");
                for (int j = 0; j < nestedElements.length(); j++) {
                    JSONObject nestedElement = nestedElements.getJSONObject(j);
                    String nestedTaskName = nestedElement.getString("name");
                    String nestedTaskId = nestedElement.getString("id");
                    String nestedTaskType = nestedElement.getString("type");
                    Map<String, Object> nestedtaskDetails = new HashMap<>();
                    nestedtaskDetails.put("TaskName", nestedTaskName);
                    TaskHandler nestedTaskHandler = TaskHandlerFactory.getTaskHandler(nestedTaskType);
                    if (nestedTaskHandler != null) {
                        JSONObject nestedTaskJson = nestedTaskHandler.createTask(nestedTaskId, nestedtaskDetails);
                        decisionCaseArray.put(nestedTaskJson);
                    }
                }
            }
        }

        decisionCasesJson.put(HelperUtil.cleanCondition(element.getError().getErrorCode()), decisionCaseArray);
        return decisionCasesJson;
    }

    public static JSONObject generateErrorBoundarySwitch(JSONObject jsonObject, JSONObject defaultCase, BPMNElement element, String lastTaskRefName) {
        JSONObject switchTask = new JSONObject();
        switchTask.put("name", HelperUtil.cleanName(element.getName()));
        switchTask.put("taskReferenceName", "simple_ref_" + element.getId());
        switchTask.put("type", "SWITCH");
        switchTask.put("decisionCases", jsonObject);
        if (defaultCase.has("defaultCase")) {
            switchTask.put("defaultCase", defaultCase.getJSONArray("defaultCase"));
        }
        switchTask.put("expression", "switchCaseValue"); // Expression for evaluation
        switchTask.put("evaluatorType", "value-param");
        JSONObject inputParameters = new JSONObject();
        inputParameters.put("switchCaseValue", "${" + lastTaskRefName + ".output}");
        switchTask.put("inputParameters", inputParameters);
        return switchTask;
    }

    public static JSONObject createEventBaseGatewaySwitchCase(String id, String name, String switchCaseValue) {
        if (name.isEmpty()) {
            name = "switch_" + id;
        }
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", "switch_ref_" + id)
                .put("inputParameters", new JSONObject()
                        .put("switchCaseValue", switchCaseValue) // Accepts dynamic value
                )
                .put("type", "SWITCH")
                .put("decisionCases", new JSONObject())
                .put("defaultCase", new JSONArray())
                .put("evaluatorType", "value-param")
                .put("expression", "switchCaseValue");
    }

}
