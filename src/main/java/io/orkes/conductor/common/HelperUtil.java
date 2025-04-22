package io.orkes.conductor.common;

import org.json.JSONArray;
import org.json.JSONObject;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;


public class HelperUtil {

    public static boolean containsElementReference(JSONArray jsonArray, String elementId) {
        String targetReferenceName = elementId + "_ref";

        for (int i = 0; i < jsonArray.length(); i++) {
            JSONObject jsonObject = jsonArray.getJSONObject(i);

            // Check if the object has a "taskReferenceName" key and matches the target
            if (jsonObject.has("taskReferenceName") &&
                    jsonObject.getString("taskReferenceName").equals(targetReferenceName)) {
            	return true; // Match found
            }

            // Handle nested structures like "decisionCases"
            if (jsonObject.has("decisionCases")) {
                JSONObject decisionCases = jsonObject.getJSONObject("decisionCases");
                for (String key : decisionCases.keySet()) {
                    JSONArray nestedArray = decisionCases.getJSONArray(key);
                    if (containsElementReference(nestedArray, elementId)) {
                        return true; // Match found in nested cases
                    }
                }
            }

            // Handle nested structures like "forkTasks"
            if (jsonObject.has("forkTasks")) {
                JSONArray forkTasks = jsonObject.getJSONArray("forkTasks");
                for (int j = 0; j < forkTasks.length(); j++) {
                    JSONArray nestedForkTasks = forkTasks.getJSONArray(j);
                    if (containsElementReference(nestedForkTasks, elementId)) {
                        return true; // Match found in nested fork tasks
                    }
                }
            }

            if (jsonObject.has("defaultCase")) {
                JSONArray defaultCaseArray = jsonObject.getJSONArray("defaultCase");
                if (containsElementReferenceInArray(defaultCaseArray, elementId)) {
                    return true; // Match found in default case
                }
            }


        }

        return false; // No match found
    }

    public static boolean containsElementReferenceInArray(JSONArray jsonArray, String elementId) {
        for (int i = 0; i < jsonArray.length(); i++) {
            JSONObject nestedObject = jsonArray.getJSONObject(i);
            if (containsElementReference(new JSONArray().put(nestedObject), elementId)) {
                return true; // Match found in nested object
            }
        }
        return false; // No match found
    }

    public static String getScriptFromScriptTask(Element element) {
        NodeList scriptNodes = element.getElementsByTagName("bpmn2:script");
        if (scriptNodes.getLength() > 0) {
            // Extract the script content (CDATA)
            String script = scriptNodes.item(0).getTextContent().trim();

            // Check if the script starts with 'println'
            if (script.startsWith("println")) {
                // Transform the script to the desired format
                return "(function () {\n  return " + script.substring(7).trim() + "\n})();";
            }

            // Return the original script if it doesn't start with 'println'
            return script;
        }
        return "";
    }


public static String cleanCondition(String condition) {
    if (condition == null) {
        return "";
    }
    // Remove ${} or #{} patterns
    condition = condition.replaceAll("\\$\\{|\\#\\{", "").replaceAll("\\}", "");
    // Remove single quotes
    condition = condition.replace("'", "");
    return condition.trim(); // Trim any leading/trailing whitespace
}


    public static String cleanName(String name) {
        return name.replaceAll("[^a-zA-Z0-9 <>#{}-]+", "");
    }




}
