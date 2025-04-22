package io.orkes.conductor.common;

import io.orkes.conductor.handler.TaskHandler;
import io.orkes.conductor.handler.TaskHandlerFactory;
import io.orkes.conductor.model.BPMNElement;
import io.orkes.conductor.model.BPMNError;
import io.orkes.conductor.model.GatewaysDTO;
import io.orkes.conductor.service.SubProcessService;
import io.orkes.conductor.task.BoundaryTask;
import io.orkes.conductor.task.EmptyEventTask;
import io.orkes.conductor.task.Fork;
import io.orkes.conductor.task.IntermediateThrowEvent;
import io.orkes.conductor.task.Join;
import io.orkes.conductor.task.SwitchCase;
import io.orkes.conductor.task.Task;
import org.json.JSONArray;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathFactory;
import java.nio.file.Path;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class BoundaryEventUtil {
    static Logger logger = LoggerFactory.getLogger(BoundaryEventUtil.class);
    public static final String TASK_REFERENCE_NAME = "taskReferenceName";
    public static final String DECISION_CASES = "decisionCases";
    public static final String BOUNDARY = "boundary";
    public static final String DEFAULT_CASE = "defaultCase";

    public static String processConditionalEventDefinition(Element childElement) {
        NodeList conditionNodes = childElement.getChildNodes();
        for (int k = 0; k < conditionNodes.getLength(); k++) {
            Node conditionNode = conditionNodes.item(k);
            if (conditionNode.getNodeType() == Node.ELEMENT_NODE) {
                Element conditionElement = (Element) conditionNode;
                String conditionTagName = conditionElement.getTagName().contains(":") ?
                        conditionElement.getTagName().split(":")[1] :
                        conditionElement.getTagName();
                if ("condition".equals(conditionTagName)) {
                    return conditionElement.getTextContent();

                }
            }
        }
        return "";
    }

    public static List<Map<String, String>> findNextTasks(Document doc, String sourceRef) {
        List<Map<String, String>> attachedTasks = new ArrayList<>();
        try {
            XPathFactory xPathFactory = XPathFactory.newInstance();
            XPath xPath = xPathFactory.newXPath();
            String expression = "//*[local-name()='sequenceFlow']";
            NodeList sequenceFlows = (NodeList) xPath.evaluate(expression, doc, XPathConstants.NODESET);

            for (int i = 0; i < sequenceFlows.getLength(); i++) {
                Element sequenceFlow = (Element) sequenceFlows.item(i);
                if (sequenceFlow.getAttribute("sourceRef").equals(sourceRef)) {
                    String targetRef = sequenceFlow.getAttribute("targetRef");
                    List<Map<String, String>> taskDetails = getTaskDetailsById(doc, targetRef);
                    if (taskDetails != null && !taskDetails.isEmpty()) {
                        attachedTasks.addAll(taskDetails);
                    }
                    attachedTasks.addAll(findNextTasks(doc, targetRef));
                }
            }
        } catch (Exception e) {
            logger.error(e.getMessage());
        }
        return attachedTasks;
    }

    private static List<Map<String, String>> getTaskDetailsById(Document doc, String taskId) {
        List<Map<String, String>> attachedTasks = new ArrayList<>();
        NodeList allTasks = doc.getElementsByTagNameNS("*", "*");
        for (int i = 0; i < allTasks.getLength(); i++) {
            Element task = (Element) allTasks.item(i);
            if (task.getAttribute("id").equals(taskId)) {
                String tagName = task.getTagName();
                String type = tagName.contains(":") ? tagName.split(":")[1] : tagName;
                Map<String, String> taskDetails = new HashMap<>();
                taskDetails.put("Taskname", task.getAttribute("name"));
                taskDetails.put("type", type);
                taskDetails.put("tagName", tagName);
                taskDetails.put("id", task.getAttribute("id"));
                attachedTasks.add(taskDetails);
            }
        }
        return attachedTasks;
    }


    public static BPMNError findErrorDetails(Document doc, String errorRef, String[] tagNames, String eventCode) {
        for (String tagName : tagNames) {
            NodeList errorNodes = doc.getElementsByTagName(tagName);
            for (int i = 0; i < errorNodes.getLength(); i++) {
                Node errorNode = errorNodes.item(i);
                if (errorNode.getNodeType() == Node.ELEMENT_NODE) {
                    Element errorElement = (Element) errorNode;
                    if (errorElement.getAttribute("id").equals(errorRef)) {
                        String id = errorElement.getAttribute("id");
                        String name = errorElement.getAttribute("name");
                        String errorCode = errorElement.getAttribute(eventCode);
                        return new BPMNError(id, name, errorCode);
                    }
                }
            }
        }
        return null;
    }


    public static Map<String, String> findCompensationTaskDetails(Document doc, String boundaryEventId) {
        String[] namespacePrefixes = {"bpmn", "bpmn2"};
        String associationTag = "association";
        String[] taskTypes = {"task", "userTask", "serviceTask", "sendTask",
                "manualTask", "businessRuleTask", "scriptTask"};

        String targetRef = null;

        for (String prefix : namespacePrefixes) {
            NodeList sequenceFlows = doc.getElementsByTagName(prefix + ":" + associationTag);
            for (int i = 0; i < sequenceFlows.getLength(); i++) {
                Element sequenceFlow = (Element) sequenceFlows.item(i);
                if (boundaryEventId.equals(sequenceFlow.getAttribute("sourceRef"))) {
                    targetRef = sequenceFlow.getAttribute("targetRef");
                    break;
                }
            }
            if (targetRef != null) {
                break;
            }
        }

        if (targetRef == null) {
            return Collections.emptyMap();
        }

        for (String prefix : namespacePrefixes) {
            for (String taskType : taskTypes) {
                NodeList tasks = doc.getElementsByTagName(prefix + ":" + taskType);
                for (int i = 0; i < tasks.getLength(); i++) {
                    Element task = (Element) tasks.item(i);
                    if (targetRef.equals(task.getAttribute("id"))) {
                        Map<String, String> taskDetails = new HashMap<>();
                        taskDetails.put("id", task.getAttribute("id"));
                        taskDetails.put("name", task.getAttribute("name"));
                        taskDetails.put("type", taskType);
                        return taskDetails;
                    }
                }
            }
        }

        return Collections.emptyMap();
    }


    public static JSONObject createDecisionCase(Map<String, String> taskData, String condition) {

        String taskType = taskData.get("type");
        String id = taskData.get("id");
        String name = taskData.get("name");
        Map<String, Object> taskDetails = Map.of(
                "TaskName", name,
                "id", id
        );
        TaskHandler handler = TaskHandlerFactory.getTaskHandler(taskType);
        return handler.createTask(id, taskDetails);
    }


    public static String getOutgoingFlowId(Element boundaryEvent) {
        String[] namespacePrefixes = {"bpmn", "bpmn2"};

        for (String prefix : namespacePrefixes) {
            NodeList outgoingNodes = boundaryEvent.getElementsByTagName(prefix + ":outgoing");
            if (outgoingNodes.getLength() > 0) {
                return outgoingNodes.item(0).getTextContent();
            }
        }

        return null;
    }


    public static Map<String, String> findTaskByIncomingFlowId(Document doc, String incomingFlowId) {

        Map<String, String> taskDetails = new HashMap<>();

        String[] taskTypes = new String[]{
                "task", "userTask", "serviceTask", "manualTask",
                "businessRuleTask", "scriptTask", "transaction",
                "sendTask", "receiveTask", "callActivity", "subProcess"
        };

        String[] namespacePrefixes = {"bpmn", "bpmn2"};

        for (String prefix : namespacePrefixes) {

            for (String taskType : taskTypes) {
                String fullTaskType = prefix + ":" + taskType;
                NodeList taskNodes = doc.getElementsByTagName(fullTaskType);

                for (int i = 0; i < taskNodes.getLength(); i++) {
                    Element task = (Element) taskNodes.item(i);


                    for (String incomingPrefix : namespacePrefixes) {
                        NodeList incomingNodes = task.getElementsByTagName(incomingPrefix + ":incoming");
                        for (int j = 0; j < incomingNodes.getLength(); j++) {
                            String incomingFlow = incomingNodes.item(j).getTextContent();
                            if (incomingFlow.equals(incomingFlowId)) {

                                taskDetails.put("id", task.getAttribute("id"));
                                taskDetails.put("name", task.getAttribute("name"));
                                taskDetails.put("type", taskType);
                                return taskDetails;
                            }
                        }
                    }
                }
            }
        }
        return taskDetails;
    }

    public static String getTimeDuration(NodeList timerChildNodes) {

        for (int k = 0; k < timerChildNodes.getLength(); k++) {
            Node timerChildNode = timerChildNodes.item(k);
            if (timerChildNode.getNodeType() == Node.ELEMENT_NODE) {
                Element timerChildElement = (Element) timerChildNode;

                String timerChildTagName = timerChildElement.getTagName().contains(":") ?
                        timerChildElement.getTagName().split(":")[1] :
                        timerChildElement.getTagName();

                switch (timerChildTagName) {
                    case "timeDuration":
                        String timeDurationValue = timerChildElement.getTextContent();
                        if (timeDurationValue.isEmpty()){
                            return null;
                        }
//                        Duration duration = Duration.parse(timeDurationValue); // Parse ISO 8601 duration
//                        return String.valueOf(duration.getSeconds());
                        try {
                            Duration duration = Duration.parse(timeDurationValue); // Parse ISO 8601 duration
                            return String.valueOf(duration.getSeconds()); // Return duration in seconds
                        } catch (DateTimeParseException e) {
                            return "invalid"; // Handle invalid format gracefully
                        }

                    default:
                        logger.error("Unknown Timer Event Definition: {}", timerChildTagName);
                        break;
                }
            }
        }

        return "";
    }

    public static String getNameByTaskReferenceName(JSONArray tasks, String taskReferenceName) {
        for (int i = 0; i < tasks.length(); i++) {
            JSONObject task = tasks.getJSONObject(i);
            if (task.getString(TASK_REFERENCE_NAME).equals(taskReferenceName)) {
                return task.getString("name");
            }
        }
        return null;
    }

    public static JSONObject createTasDefinition(String taskName, String time) {
        JSONObject taskDefinition = new JSONObject();
        taskDefinition.put("name", taskName != null ? taskName : "DefaultTaskName");
        taskDefinition.put("description", "Task Definition ");
        taskDefinition.put("retryCount", 1);
        taskDefinition.put("timeoutSeconds", Integer.parseInt(time));
        taskDefinition.put("inputKeys", new JSONArray());
        taskDefinition.put("outputKeys", new JSONArray());
        taskDefinition.put("timeoutPolicy", "TIME_OUT_WF");
        taskDefinition.put("retryLogic", "FIXED");
        taskDefinition.put("retryDelaySeconds", 60);
        taskDefinition.put("responseTimeoutSeconds", 10);
        taskDefinition.put("concurrentExecLimit", 0);
        taskDefinition.put("inputTemplate", new JSONObject());
        taskDefinition.put("rateLimitPerFrequency", 0);
        taskDefinition.put("rateLimitFrequencyInSeconds", 1);
        taskDefinition.put("ownerEmail", "ajin.thampi@innovaturelabs.com");
        taskDefinition.put("pollTimeoutSeconds", 3600);
        taskDefinition.put("backoffScaleFactor", 1);
        taskDefinition.put("totalTimeoutSeconds", 0);
        taskDefinition.put("enforceSchema", false);
        return taskDefinition;
    }

    public static void createBoundaryEvent(BPMNElement element, JSONArray jsonArray, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows, String timeZone) {
        for (BPMNElement outgoing : element.getOutgoingElements()) {

            if ("conditionalEventDefinition".equals(outgoing.getSubType()) && outgoing.isInterruptingFlag()) {
                JSONObject conditionalEventDefinition = createconditionalEventDefinition(element, addedElementChecking, folderPath, messageFlows);
                jsonArray.put(conditionalEventDefinition);
            }
            if ("conditionalEventDefinition".equals(outgoing.getSubType()) && !outgoing.isInterruptingFlag()) {
                JSONObject conditionalEventDefinition = createNonInterruptingCondition(element, addedElementChecking, folderPath, messageFlows);
                jsonArray.put(conditionalEventDefinition);
                JSONObject joinJsonObject = Join.createJoin(element.getId(), Collections.emptyList());
                jsonArray.put(joinJsonObject);
            }
            if ("errorEventDefinition".equals(outgoing.getSubType())) {
                JSONObject errorEventDefinition = createerrorEventDefinition(element, addedElementChecking, folderPath, messageFlows);
                jsonArray.put(errorEventDefinition);
            }
            if ("compensateEventDefinition".equals(outgoing.getSubType())) {
                JSONObject compensateEventDefinition = createcompensateEventDefinition(element, addedElementChecking, folderPath, messageFlows);
                jsonArray.put(compensateEventDefinition);
            }
            if ("timerEventDefinition".equals(outgoing.getSubType()) && !outgoing.isInterruptingFlag()) {
                JSONObject timerEventDefinition = createtimerEventDefinition(element, addedElementChecking, folderPath, messageFlows, timeZone);
                jsonArray.put(timerEventDefinition);
                JSONObject joinJsonObject = Join.createJoin(element.getId(), Collections.emptyList());
                jsonArray.put(joinJsonObject);
            }

            if ("signalEventDefinition".equals(outgoing.getSubType()) && outgoing.isInterruptingFlag()) {
                JSONObject conditionalEventDefinition = createSignalEventDefinition(element, addedElementChecking, folderPath, messageFlows);
                jsonArray.put(conditionalEventDefinition);
                JSONObject joinJsonObject = Join.createJoin(element.getId(), Collections.emptyList());
                jsonArray.put(joinJsonObject);
            }
            if ("signalEventDefinition".equals(outgoing.getSubType()) && !outgoing.isInterruptingFlag()) {
                JSONObject conditionalEventDefinition = createNonInterruptingSignal(element, addedElementChecking, folderPath, messageFlows);
                jsonArray.put(conditionalEventDefinition);
                JSONObject joinJsonObject = Join.createJoin(element.getId(), Collections.emptyList());
                jsonArray.put(joinJsonObject);
            }
            if ("messageEventDefinition".equals(outgoing.getSubType()) && outgoing.isInterruptingFlag()) {
                JSONObject messageEventDefinitionEventTask = EmptyEventTask.createEmptyEventTask(element.getId());
                JSONObject messageEventDefinitionWaitTask = Task.createWaitTaskWithInputParameter(element.getId());
                JSONObject messageEventDefinition = createMessageEventDefinition(element, addedElementChecking, folderPath, messageFlows);
                jsonArray.put(messageEventDefinitionEventTask);
                jsonArray.put(messageEventDefinitionWaitTask);
                jsonArray.put(messageEventDefinition);
            }
            if ("messageEventDefinition".equals(outgoing.getSubType()) && !outgoing.isInterruptingFlag()) {
                JSONObject messageEventDefinition = createNonInterruptingMessageEventDefinition(element, addedElementChecking, folderPath, messageFlows);
                jsonArray.put(messageEventDefinition);
                JSONObject joinJsonObject = Join.createJoin(element.getId(), Collections.emptyList());
                jsonArray.put(joinJsonObject);
            }
            if ("escalationEventDefinition".equals(outgoing.getSubType()) && outgoing.isInterruptingFlag()) {
                JSONObject escalationEventDefinition = createEscalationEventDefinition(element, addedElementChecking, folderPath, messageFlows);
                for (int i = 0; i < jsonArray.length(); i++) {
                    JSONObject node = jsonArray.getJSONObject(i);
                    if (node.has(TASK_REFERENCE_NAME) && node.getString(TASK_REFERENCE_NAME).equals(element.getId() + "_ref")) {
                        node.put("optional", true);
                    }
                }
                jsonArray.put(escalationEventDefinition);

            }
            if ("escalationEventDefinition".equals(outgoing.getSubType()) && !outgoing.isInterruptingFlag()) {
                JSONObject escalationEventDefinitionNonInterrupting = createEscalationEventDefinitionNonInterrupting(element, addedElementChecking, folderPath, messageFlows);
                for (int i = 0; i < jsonArray.length(); i++) {
                    JSONObject node = jsonArray.getJSONObject(i);
                    if (node.has(TASK_REFERENCE_NAME) && node.getString(TASK_REFERENCE_NAME).equals(element.getId() + "_ref")) {
                        node.put("optional", true);
                    }
                }
                jsonArray.put(escalationEventDefinitionNonInterrupting);
                JSONObject joinJsonObject = Join.createJoin(element.getId(), Collections.emptyList());
                jsonArray.put(joinJsonObject);
            }
        }
    }

    private static JSONObject createtimerEventDefinition(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows, String timeZone) {
        JSONObject forkJsonObject = Fork.createFork(element.getId(), element.getName());
        JSONArray parallelTasks = new JSONArray();

        for (BPMNElement outgoing : element.getOutgoingElements()) {
            if ("timerEventDefinition".equals(outgoing.getSubType())) {
                Map<String, List<BPMNElement>> listMap = new HashMap<>();
                BPMNElement elementDemo = new BPMNElement();
                elementDemo.setId(BOUNDARY);
                listMap.put(BOUNDARY, List.of(elementDemo));
                JSONObject timerWaitTask = BoundaryTask.createTimerBoundaryNonInterruptingEvent(outgoing.getId(), outgoing.getName(), outgoing.getScript(), timeZone, outgoing.getTimeType());
                JSONArray taskBranch = new JSONArray();
                taskBranch.put(timerWaitTask);
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                        messageFlows, false);
                taskBranch.putAll(gatewaysDTO.getJsonArray());
                parallelTasks.put(taskBranch);
            } else if (outgoing.getType().equals("endEvent") || outgoing.getSubType() == null) {
                Map<String, List<BPMNElement>> listMap = new HashMap<>();
                BPMNElement elementDemo = new BPMNElement();
                elementDemo.setId(BOUNDARY);
                listMap.put(BOUNDARY, List.of(elementDemo));
                GatewaysDTO gatewaysDTO1 = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                        messageFlows, false);
                parallelTasks.put(gatewaysDTO1.getJsonArray());
            }

        }
        forkJsonObject.put("forkTasks", parallelTasks);
        return forkJsonObject;
    }

    private static JSONObject createcompensateEventDefinition(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {
        JSONObject compensateEventDefinitionSwitchCaseJsonObject = SwitchCase.createCompensationBoundarySwitchCase(element.getId(), element.getId());
        for (BPMNElement outgoing : element.getOutgoingElements()) {
            if ("compensateEventDefinition".equals(outgoing.getSubType())) {
                JSONObject decisionCase = BoundaryEventUtil.createDecisionCase(outgoing.getVariables(), "true");
                JSONArray array = new JSONArray();
                array.put(decisionCase);
                compensateEventDefinitionSwitchCaseJsonObject
                        .getJSONObject(DECISION_CASES)
                        .put("true", array);
            } else if (outgoing.getSubType() == null) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                JSONArray defaultJsonArray = new JSONArray(gatewaysDTO.getJsonArray());
                compensateEventDefinitionSwitchCaseJsonObject.getJSONArray(DEFAULT_CASE).putAll(defaultJsonArray);
            }
        }
        return compensateEventDefinitionSwitchCaseJsonObject;
    }

    private static JSONObject createerrorEventDefinition(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {

        JSONObject errorEventDefinitionSwitchCaseJsonObject = SwitchCase.createErrorBoundarySwitchCase(element.getId(), element.getId());
        for (BPMNElement outgoing : element.getOutgoingElements()) {
            if ("errorEventDefinition".equals(outgoing.getSubType())) {
                if (outgoing.getError() != null) {
                    GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                            messageFlows, false);
                    errorEventDefinitionSwitchCaseJsonObject.getJSONObject(DECISION_CASES).put(outgoing.getError().getErrorCode(), gatewaysDTO.getJsonArray());
                } else {
                    GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                            messageFlows, false);
                    errorEventDefinitionSwitchCaseJsonObject.getJSONObject(DECISION_CASES).put("empty-error", gatewaysDTO.getJsonArray());
                }
            } else if (outgoing.getSubType() == null) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                JSONArray defaultJsonArray = new JSONArray(gatewaysDTO.getJsonArray());
                errorEventDefinitionSwitchCaseJsonObject.getJSONArray(DEFAULT_CASE).putAll(defaultJsonArray);

            }
        }
        return errorEventDefinitionSwitchCaseJsonObject;
    }

    private static JSONObject createNonInterruptingCondition(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {
        JSONObject forkJsonObject = Fork.createFork(element.getId(), element.getName());
        JSONArray parallelTasks = new JSONArray();
        JSONObject switchCaseJsonObject1 = SwitchCase.createSwitchCase(element.getId(), element.getName());
        for (BPMNElement outgoing : element.getOutgoingElements()) {
            JSONArray switchArray = new JSONArray();
            if ("conditionalEventDefinition".equals(outgoing.getSubType())) {
                Map<String, List<BPMNElement>> listMap = new HashMap<>();
                BPMNElement elementDemo = new BPMNElement();
                elementDemo.setId(BOUNDARY);
                listMap.put(BOUNDARY, List.of(elementDemo));
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                        messageFlows, false);
                switchCaseJsonObject1.getJSONObject(DECISION_CASES).put(outgoing.getCondition(), gatewaysDTO.getJsonArray());
                switchArray.put(switchCaseJsonObject1);
                parallelTasks.put(switchArray);
            } else if (outgoing.getSubType() == null) {
                Map<String, List<BPMNElement>> listMap = new HashMap<>();
                BPMNElement elementDemo = new BPMNElement();
                elementDemo.setId(BOUNDARY);
                listMap.put(BOUNDARY, List.of(elementDemo));
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                        messageFlows, false);
                parallelTasks.put(gatewaysDTO.getJsonArray());
            }
        }
        forkJsonObject.put("forkTasks", parallelTasks);


        return forkJsonObject;
    }

    private static JSONObject createconditionalEventDefinition(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {

        JSONObject switchCaseJsonObject1 = SwitchCase.createSwitchCase(element.getId(), element.getName());
        for (BPMNElement outgoing : element.getOutgoingElements()) {
            if ("conditionalEventDefinition".equals(outgoing.getSubType())) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                switchCaseJsonObject1.getJSONObject(DECISION_CASES).put("", gatewaysDTO.getJsonArray());
            }
            if (outgoing.getSubType() == null) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                JSONArray defaultJsonArray = new JSONArray(gatewaysDTO.getJsonArray());
                switchCaseJsonObject1.getJSONArray(DEFAULT_CASE).putAll(defaultJsonArray);

            }
        }
        return switchCaseJsonObject1;
    }

    private static JSONObject createNonInterruptingSignal(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {
        JSONObject forkJsonObject = Fork.createFork(element.getId(), element.getName());
        JSONArray parallelTasks = new JSONArray();
        for (BPMNElement outgoing : element.getOutgoingElements()) {

            if ("signalEventDefinition".equals(outgoing.getSubType())) {
                Map<String, List<BPMNElement>> listMap = new HashMap<>();
                BPMNElement elementDemo = new BPMNElement();
                elementDemo.setId(BOUNDARY);
                listMap.put(BOUNDARY, List.of(elementDemo));
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                        messageFlows, false);
                parallelTasks.put(gatewaysDTO.getJsonArray());
            } else if ("signal".equals(outgoing.getSubType())) {
                if ("intermediateThrowEvent".equals(outgoing.getType())) {
                    Map<String, List<BPMNElement>> listMap = new HashMap<>();
                    BPMNElement elementDemo = new BPMNElement();
                    elementDemo.setId(BOUNDARY);
                    listMap.put(BOUNDARY, List.of(elementDemo));
                    GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                            messageFlows, false);
                    parallelTasks.put(gatewaysDTO.getJsonArray());
                } else if ("intermediateCatchEvent".equals(outgoing.getType())) {
                    Map<String, List<BPMNElement>> listMap = new HashMap<>();
                    BPMNElement elementDemo = new BPMNElement();
                    elementDemo.setId(BOUNDARY);
                    listMap.put(BOUNDARY, List.of(elementDemo));
                    GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                            messageFlows, false);
                    parallelTasks.put(gatewaysDTO.getJsonArray());
                }
            } else if (outgoing.getSubType() == null) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                parallelTasks.put(gatewaysDTO.getJsonArray());
            }else if ("message".equals(outgoing.getSubType())) {
                if ("intermediateThrowEvent".equals(outgoing.getType())) {
                    Map<String, List<BPMNElement>> listMap = new HashMap<>();
                    BPMNElement elementDemo = new BPMNElement();
                    elementDemo.setId(BOUNDARY);
                    listMap.put(BOUNDARY, List.of(elementDemo));
                    GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                            messageFlows, false);
                    parallelTasks.put(gatewaysDTO.getJsonArray());
                } else if ("intermediateCatchEvent".equals(outgoing.getType())) {
                    Map<String, List<BPMNElement>> listMap = new HashMap<>();
                    BPMNElement elementDemo = new BPMNElement();
                    elementDemo.setId(BOUNDARY);
                    listMap.put(BOUNDARY, List.of(elementDemo));
                    GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                            messageFlows, false);
                    parallelTasks.put(gatewaysDTO.getJsonArray());
                }
            }
        }
        forkJsonObject.put("forkTasks", parallelTasks);


        return forkJsonObject;
    }

    private static JSONObject createSignalEventDefinition(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {

        JSONObject forkJsonObject = Fork.createFork(element.getId(), element.getName());
        JSONObject switchCaseJsonObject1 = SwitchCase.createSwitchCase(element.getId(), element.getName());
        JSONArray parallelTasks = new JSONArray();
        for (BPMNElement outgoing : element.getOutgoingElements()) {

            if ("signalEventDefinition".equals(outgoing.getSubType())) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                parallelTasks.put(gatewaysDTO.getJsonArray());
            } else if ("signal".equals(outgoing.getSubType())) {
                JSONArray switchArray = new JSONArray();
                if ("intermediateThrowEvent".equals(outgoing.getType())) {
                    switchArray.put(IntermediateThrowEvent.getIntermediateThrowEvent(outgoing));
                    addedElementChecking.add(outgoing.getId());
                    for (BPMNElement bpInter : outgoing.getOutgoingElements()) {
                        GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(bpInter, addedElementChecking, folderPath, false, Collections.emptyMap(),
                                messageFlows, false);
                        switchCaseJsonObject1.getJSONObject(DECISION_CASES).put("cond", gatewaysDTO.getJsonArray());
                        switchArray.put(switchCaseJsonObject1);
                    }
                    parallelTasks.put(switchArray);
                } else if ("intermediateCatchEvent".equals(outgoing.getType())) {
                    GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                            messageFlows, false);
                    parallelTasks.put(gatewaysDTO.getJsonArray());
                }
            } else if (outgoing.getSubType() == null) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                parallelTasks.put(gatewaysDTO.getJsonArray());
            }else if ("message".equals(outgoing.getSubType())) {
                JSONArray switchArray = new JSONArray();
                if ("intermediateThrowEvent".equals(outgoing.getType())) {
                    switchArray.put(IntermediateThrowEvent.getIntermediateThrowEvent(outgoing));
                    addedElementChecking.add(outgoing.getId());
                    for (BPMNElement bpInter : outgoing.getOutgoingElements()) {
                        GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(bpInter, addedElementChecking, folderPath, false, Collections.emptyMap(),
                                messageFlows, false);
                        switchCaseJsonObject1.getJSONObject(DECISION_CASES).put("cond", gatewaysDTO.getJsonArray());
                        switchArray.put(switchCaseJsonObject1);
                    }
                    parallelTasks.put(switchArray);
                } else if ("intermediateCatchEvent".equals(outgoing.getType())) {
                    GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                            messageFlows, false);
                    parallelTasks.put(gatewaysDTO.getJsonArray());
                }
            }
        }
        forkJsonObject.put("forkTasks", parallelTasks);


        return forkJsonObject;
    }

    private static JSONObject createMessageEventDefinition(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {
        String inputValue = "${wait_" + element.getId() + "_ref.input.eventType}";
        JSONObject switchCaseJsonObject1 = SwitchCase.createEventBaseGatewaySwitchCase(element.getId(), element.getName(), inputValue);
        for (BPMNElement outgoing : element.getOutgoingElements()) {
            if ("messageEventDefinition".equals(outgoing.getSubType())) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                switchCaseJsonObject1.getJSONObject(DECISION_CASES).put("interrupting", gatewaysDTO.getJsonArray());
            }
            if (outgoing.getSubType() == null) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                JSONArray defaultJsonArray = new JSONArray(gatewaysDTO.getJsonArray());
                switchCaseJsonObject1.getJSONArray(DEFAULT_CASE).putAll(defaultJsonArray);

            }
        }
        return switchCaseJsonObject1;
    }

    private static JSONObject createNonInterruptingMessageEventDefinition(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {
        JSONObject forkJsonObject = Fork.createFork(element.getId(), element.getName());
        JSONArray parallelTasks = new JSONArray();
        JSONObject eventTask = EmptyEventTask.createEmptyEventTask(element.getId());
        JSONObject waitTask = Task.createWaitTaskWithOptional(element.getId());
        String inputValue = "${wait_" + element.getId() + "_ref.status}";
        JSONObject switchCaseJsonObject1 = SwitchCase.createEventBaseGatewaySwitchCase(element.getId(), element.getName(), inputValue);
        JSONArray switchArray = new JSONArray();
        switchArray.put(eventTask);
        switchArray.put(waitTask);
        for (BPMNElement outgoing : element.getOutgoingElements()) {

            if ("messageEventDefinition".equals(outgoing.getSubType())) {
                Map<String, List<BPMNElement>> listMap = new HashMap<>();
                BPMNElement elementDemo = new BPMNElement();
                elementDemo.setId(BOUNDARY);
                listMap.put(BOUNDARY, List.of(elementDemo));
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                        messageFlows, false);
                switchCaseJsonObject1.getJSONObject(DECISION_CASES).put("COMPLETED", gatewaysDTO.getJsonArray());
                switchArray.put(switchCaseJsonObject1);
                parallelTasks.put(switchArray);
            } else if (outgoing.getSubType() == null) {
                Map<String, List<BPMNElement>> listMap = new HashMap<>();
                BPMNElement elementDemo = new BPMNElement();
                elementDemo.setId(BOUNDARY);
                listMap.put(BOUNDARY, List.of(elementDemo));
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                        messageFlows, false);
                parallelTasks.put(gatewaysDTO.getJsonArray());
            }
        }
        forkJsonObject.put("forkTasks", parallelTasks);


        return forkJsonObject;
    }

    private static JSONObject createEscalationEventDefinition(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {

        String inputValue = "${" + element.getId() + "_ref.status}";
        JSONObject switchCaseJsonObject1 = SwitchCase.createEventBaseGatewaySwitchCase(element.getId(), element.getName(), inputValue);
        for (BPMNElement outgoing : element.getOutgoingElements()) {
            if ("escalationEventDefinition".equals(outgoing.getSubType())) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                JSONArray defaultJsonArray = new JSONArray(gatewaysDTO.getJsonArray());
                switchCaseJsonObject1.getJSONArray(DEFAULT_CASE).putAll(defaultJsonArray);
            } else if (outgoing.getType().equals("endEvent") || outgoing.getSubType() == null) {
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, Collections.emptyMap(),
                        messageFlows, false);
                JSONArray defaultJsonArray = new JSONArray(gatewaysDTO.getJsonArray());
                switchCaseJsonObject1.getJSONObject(DECISION_CASES).put("COMPLETED", defaultJsonArray);

            }
        }
        return switchCaseJsonObject1;
    }

    private static JSONObject createEscalationEventDefinitionNonInterrupting(BPMNElement element, Set<String> addedElementChecking, Path folderPath, Set<String> messageFlows) {
        JSONObject forkJsonObject = Fork.createFork(element.getId(), element.getName());
        JSONArray parallelTasks = new JSONArray();
        String inputValue = "${" + element.getId() + "_ref.status}";
        JSONObject switchCaseJsonObject1 = SwitchCase.createEventBaseGatewaySwitchCase(element.getId(), element.getName(), inputValue);
        JSONArray switchArray = new JSONArray();
        for (BPMNElement outgoing : element.getOutgoingElements()) {
            if ("escalationEventDefinition".equals(outgoing.getSubType())) {
                Map<String, List<BPMNElement>> listMap = new HashMap<>();
                BPMNElement elementDemo = new BPMNElement();
                elementDemo.setId(BOUNDARY);
                listMap.put(BOUNDARY, List.of(elementDemo));
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                        messageFlows, false);
                switchCaseJsonObject1.getJSONObject(DECISION_CASES).put("COMPLETED", new JSONArray());
                switchCaseJsonObject1.getJSONArray(DEFAULT_CASE).putAll(gatewaysDTO.getJsonArray());

                switchArray.put(switchCaseJsonObject1);
                parallelTasks.put(switchArray);


            } else if (outgoing.getType().equals("endEvent") || outgoing.getSubType() == null) {
                Map<String, List<BPMNElement>> listMap = new HashMap<>();
                BPMNElement elementDemo = new BPMNElement();
                elementDemo.setId(BOUNDARY);
                listMap.put(BOUNDARY, List.of(elementDemo));
                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, false, listMap,
                        messageFlows, false);
                parallelTasks.put(gatewaysDTO.getJsonArray());
            }
        }
        forkJsonObject.put("forkTasks", parallelTasks);


        return forkJsonObject;
    }
    public static String collectTaskIds(BPMNElement element, Set<String> removeId) {
        if (element == null) return null;

           // Recursively traverse outgoing elements
        if (element.getOutgoingElements() != null) {
            for (BPMNElement child : element.getOutgoingElements()) {
                collectTaskIds(child, removeId);
                removeId.add(child.getId());
            }
        }
        return null;
    }

}