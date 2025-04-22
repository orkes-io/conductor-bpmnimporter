package io.orkes.conductor.common;

import io.orkes.conductor.handler.TaskHandler;
import io.orkes.conductor.handler.TaskHandlerFactory;
import io.orkes.conductor.model.BPMNElement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;
import org.json.JSONArray;
import org.json.JSONObject;

import java.util.*;

public class MultiInstanceUtil {

    static Logger logger = LoggerFactory.getLogger(MultiInstanceUtil.class);
    public static List<Map<String, Object>> getInputCollection(Element element) {
        List<Map<String, Object>> inputCollectionList = new ArrayList<>();

        try {
            // Ensure the element is not null and has the expected tag name starting with "bpmn", "bpmn2", or "none"
            if (element == null ||
                    (!element.getTagName().startsWith("bpmn") &&
                            !element.getTagName().startsWith("bpmn2"))) {
                logger.error("Invalid element passed. Expected a tag starting with <bpmn>, <bpmn2>, or <none>.");
                return inputCollectionList;
            }


            NodeList extensionElementsList = element.getElementsByTagName("bpmn:extensionElements");
            if (extensionElementsList.getLength() == 0) {
                extensionElementsList = element.getElementsByTagName("bpmn2:extensionElements");
            }

            if (extensionElementsList.getLength() > 0) {
                Element extensionElement = (Element) extensionElementsList.item(0);

                // Look for "zeebe:loopCharacteristics" inside "bpmn:extensionElements" or "bpmn2:extensionElements"
                NodeList zeebeElements = extensionElement.getElementsByTagName("zeebe:loopCharacteristics");
                for (int j = 0; j < zeebeElements.getLength(); j++) {
                    Element zeebeElement = (Element) zeebeElements.item(j);

                    // Process the "inputCollection" attribute
                    if (zeebeElement.hasAttribute("inputCollection")) {
                        String inputCollectionJson = zeebeElement.getAttribute("inputCollection");

                        // Remove leading '=' if present and validate as JSON array
                        if (inputCollectionJson != null && inputCollectionJson.trim().startsWith("=")) {
                            inputCollectionJson = inputCollectionJson.trim().substring(1);
                        }

                        if (inputCollectionJson != null && inputCollectionJson.trim().startsWith("[") && inputCollectionJson.trim().endsWith("]")) {
                            // Parse JSON string into a list of maps
                            JSONArray jsonArray = new JSONArray(inputCollectionJson);
                            for (int k = 0; k < jsonArray.length(); k++) {
                                JSONObject jsonObject = jsonArray.getJSONObject(k);
                                inputCollectionList.add(jsonObject.toMap());
                            }
                        } else {
                            logger.error("Invalid JSON array format: {}", inputCollectionJson);
                        }
                    }
                }
            }
        } catch (Exception e) {
            logger.error(e.getMessage());
        }

        return inputCollectionList; // Return the list or an empty list if no data is found
    }


    public static JSONObject createDynamicTasksJson(BPMNElement element) {
        // Retrieve the input collection
        List<Map<String, Object>> inputCollection = element.getInputCollection();
        // Create dynamicTasks and dynamicTasksInput JSON objects
        JSONArray dynamicTasks = new JSONArray();
        JSONObject dynamicTasksInput = new JSONObject();
        LinkedHashMap<String, JSONObject> orderedDynamicTasksInput = new LinkedHashMap<>();

        for (int i = 0; i < inputCollection.size(); i++) {

            TaskHandler taskHandler = TaskHandlerFactory.getTaskHandler(element.getSubType());

            Map<String, Object> taskDetails = new HashMap<>();
            taskDetails.put("TaskName", element.getSubType());
            String taskReferenceName= element.getId()+i;
            JSONObject task = taskHandler.createTask(taskReferenceName,taskDetails);
            dynamicTasks.put(task);
            JSONObject taskInput = new JSONObject(inputCollection.get(i));
            orderedDynamicTasksInput.put(taskReferenceName+"_ref"  , taskInput);
        }

        orderedDynamicTasksInput.forEach(dynamicTasksInput::put);

        JSONObject result = new JSONObject();
        result.put("dynamicTasks", dynamicTasks);
        result.put("dynamicTasksInput", dynamicTasksInput);

        return result;
    }
}
