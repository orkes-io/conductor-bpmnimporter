package io.orkes.conductor.service;

import io.orkes.conductor.common.BoundaryEventUtil;
import io.orkes.conductor.common.BpmnCycleDetector;
import io.orkes.conductor.common.CircularReferenceFinding;
import io.orkes.conductor.common.ErrorChecking;
import io.orkes.conductor.common.IntermediateEventUtil;
import io.orkes.conductor.common.LaneErrorCase;
import io.orkes.conductor.common.ProcessingChildXML;
import io.orkes.conductor.common.SubTypeSelection;
import io.orkes.conductor.common.UnSupportedTasks;
import io.orkes.conductor.enumerator.CamundaKeys;
import io.orkes.conductor.exceptionhandle.exception.CommonException;
import io.orkes.conductor.exceptionhandle.exception.CycleException;
import io.orkes.conductor.exceptionhandle.exception.EmptyBPMNFileException;
import io.orkes.conductor.exceptionhandle.exception.IncompleteBpmnException;
import io.orkes.conductor.exceptionhandle.exception.MultipleJoiningTaskException;
import io.orkes.conductor.exceptionhandle.exception.MultipleStartEventException;
import io.orkes.conductor.exceptionhandle.exception.NameRequiredException;
import io.orkes.conductor.exceptionhandle.exception.RefNameRequiredException;
import io.orkes.conductor.exceptionhandle.exception.SequentialLaneNotSupportedException;
import io.orkes.conductor.exceptionhandle.exception.TimerException;
import io.orkes.conductor.exceptionhandle.exception.UnlinkedStartEventException;
import io.orkes.conductor.exceptionhandle.exception.UnlinkedTasksException;
import io.orkes.conductor.exceptionhandle.exception.UnsupportedEventBasedTaskException;
import io.orkes.conductor.exceptionhandle.exception.UnsupportedTaskException;
import io.orkes.conductor.handler.tasks.BusinessTaskHandler;
import io.orkes.conductor.handler.tasks.HumanTaskHandler;
import io.orkes.conductor.handler.tasks.InlineTaskHandler;
import io.orkes.conductor.model.BPMNElement;
import io.orkes.conductor.model.BPMNError;
import io.orkes.conductor.model.CreateJSONElement;
import io.orkes.conductor.model.GatewaysDTO;
import io.orkes.conductor.model.SubProcessElement;
import io.orkes.conductor.task.Common;
import io.orkes.conductor.task.DoWhile;
import io.orkes.conductor.task.DynamicFork;
import io.orkes.conductor.task.EmptyEventTask;
import io.orkes.conductor.task.EndEvent;
import io.orkes.conductor.task.Fork;
import io.orkes.conductor.task.InclusiveGateway;
import io.orkes.conductor.task.IntermediateCatchEvent;
import io.orkes.conductor.task.IntermediateThrowEvent;
import io.orkes.conductor.task.Join;
import io.orkes.conductor.task.ServiceTask;
import io.orkes.conductor.task.StartEvent;
import io.orkes.conductor.task.SubProcess;
import io.orkes.conductor.task.SwitchCase;
import io.orkes.conductor.task.Task;
import io.orkes.conductor.task.UpdateTask;
import org.json.JSONArray;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.SAXException;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.orkes.conductor.common.BoundaryEventUtil.collectTaskIds;
import static io.orkes.conductor.common.BoundaryEventUtil.createBoundaryEvent;
import static io.orkes.conductor.common.BoundaryEventUtil.createTasDefinition;
import static io.orkes.conductor.common.BoundaryEventUtil.findCompensationTaskDetails;
import static io.orkes.conductor.common.BoundaryEventUtil.findErrorDetails;
import static io.orkes.conductor.common.BoundaryEventUtil.findNextTasks;
import static io.orkes.conductor.common.BoundaryEventUtil.findTaskByIncomingFlowId;
import static io.orkes.conductor.common.BoundaryEventUtil.getNameByTaskReferenceName;
import static io.orkes.conductor.common.BoundaryEventUtil.getOutgoingFlowId;
import static io.orkes.conductor.common.BoundaryEventUtil.getTimeDuration;
import static io.orkes.conductor.common.BpmnConstants.AUTO_GENERATED;
import static io.orkes.conductor.common.BpmnConstants.CONDITION;
import static io.orkes.conductor.common.BpmnConstants.CONDITION_BRANCH_MISSING_COMPLEX;
import static io.orkes.conductor.common.BpmnConstants.CONDITION_BRANCH_MISSING_EXCLUSIVE;
import static io.orkes.conductor.common.BpmnConstants.CONDITION_BRANCH_MISSING_INCLUSIVE;
import static io.orkes.conductor.common.BpmnConstants.DATE_PATTERN;
import static io.orkes.conductor.common.BpmnConstants.DECISION_CASES;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_EMPTY_BPMN;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_CALL_ACTIVITY;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_CALL_END_TASK;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_CALL_SEND_TASK;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_CALL_TRANSACTION;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_INTERMEDIATE_CATCH;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_INTERMEDIATE_THROW;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_SCRIPT_TASK;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_SERVICE_TASK;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_SUB_PROCESS;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_JOIN_TASK;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_MULTIPLE_START;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_BOUNDARY_INTERMEDIATE_MISSING_TIME_AND_TYPE;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_BOUNDARY_INTERRUPTING_INVALID_TIME_FORMAT;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_BOUNDARY_INTERRUPTING_MISSING_TIME;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_BOUNDARY_INTERRUPTING_MISSING_TIME_AND_TYPE;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_BOUNDARY_INTERRUPTING_WRONG_TYPE;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_BOUNDARY_NON_INTERRUPTING_MISSING_TIME;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_BOUNDARY_NON_INTERRUPTING_MISSING_TIME_AND_TYPE;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_BOUNDARY_NON_INTERRUPTING_MISSING_TIME_DURATION;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_BOUNDARY_NON_INTERRUPTING_TIME_INVALID_FORMAT;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_INTERMEDIATE_CATCH_TIME_INVALID_FORMAT;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_INTERMEDIATE_CATCH_TIME_MISSING_TIME_DATE;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_INTERMEDIATE_CATCH_TIME_MISSING_TIME_DURATION;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_START;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_TIMER_START_INVALID_TIME;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_CALL_ACTIVITY;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_EVENT_BASED_GATEWAY;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_EXCLUSIVE_GATEWAY;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_INCLUSIVE_GATEWAY;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_INTERMEDIATE_CATCH_EVENT;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_INTERMEDIATE_THROW_EVENT;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_PARALLEL_GATEWAY;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_SCRIPT_TASK;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_SEND_TASK;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_SERVICE_TASK;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_SUBPROCESS;
import static io.orkes.conductor.common.BpmnConstants.ERROR_MESSAGE_UNLINKED_TRANSACTION;
import static io.orkes.conductor.common.BpmnConstants.FORK_TASKS;
import static io.orkes.conductor.common.BpmnConstants.INPUT_PARAMETERS;
import static io.orkes.conductor.common.BpmnConstants.IS_FOR_COMPENSATION;
import static io.orkes.conductor.common.BpmnConstants.SIGNAL;
import static io.orkes.conductor.common.BpmnConstants.TASKS;
import static io.orkes.conductor.common.BpmnConstants.TEN_SECONDS;
import static io.orkes.conductor.common.BpmnConstants.TIME_DATE;
import static io.orkes.conductor.common.BpmnConstants.TIME_DURATION;
import static io.orkes.conductor.common.HelperUtil.containsElementReference;
import static io.orkes.conductor.common.HelperUtil.getScriptFromScriptTask;
import static io.orkes.conductor.common.MultiInstanceUtil.createDynamicTasksJson;
import static io.orkes.conductor.common.MultiInstanceUtil.getInputCollection;
import static io.orkes.conductor.common.SubTypeSelection.timerEventProcessing;
import static io.orkes.conductor.common.SubTypeSelection.timerEventTypeProcessing;

public class BPMNFileProcessing {
    private String timeZone = "05:30";
    public static final String EVENT_DEFINITION = "EventDefinition";
    public static final String UNLINKED_TASK_FOUND = "Unlinked task found ";
    public static final String NAME_REQUIRED_FOR = "Name required for :";
    public static final String UNLINKED_GATEWAY_FOUND = "Unlinked gateway found ";
    public static final String SUBPROCESS = "subProcess";
    public static final String MULTIPLE_JOIN_ERROR = "Multiple joining to task found";
    public static final String UNSUPPORTED_TASK_TO_GATEWAY =
            "UnSupported Task attached to an event based gateway";

  private static final Logger logger = LoggerFactory.getLogger(BPMNFileProcessing.class);

    public BPMNFileProcessing() {
    }

    public BPMNFileProcessing(String timeZone) {
        this.timeZone = timeZone;
    }

    public List<Map<String, Object>> parseBpmnFile(
            String bpmnFile, String originalFileName, String tempDirectory)
            throws ParserConfigurationException, IOException, SAXException {

        if (BpmnCycleDetector.detectCycleInBpmn(bpmnFile)) {
            throw new CycleException("BPMN file contains a circular reference");
        }

        //        String fileName =
        // Objects.requireNonNull(bpmnFile.getOriginalFilename()).split("\\.")[0];
        Path folderPath = Paths.get(tempDirectory, originalFileName);

        String bpmnXML = new String(bpmnFile.getBytes(), StandardCharsets.UTF_8);
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        DocumentBuilder builder = factory.newDocumentBuilder();
        Document doc = builder.parse(new ByteArrayInputStream(bpmnXML.getBytes()));
        NodeList elements = doc.getElementsByTagName("*");
        //        String originalFileName = bpmnFile.getOriginalFilename();
        Set<String> unsupportedTasks = new HashSet<>();
        JSONObject jsonData = Common.createIntialCode(originalFileName);
        if (!Files.exists(folderPath)) {
            Files.createDirectories(folderPath);
        }

        Map<String, BPMNElement> elementTaskMaps = new HashMap<>();
        Map<String, String[]> flows = new LinkedHashMap<>();
        String startEventId = null;
        Set<String> duplicateChecking = new HashSet<>();
        List<String> boundaryDuplicateIds = new ArrayList<>();
        List<Element> sequenceElements = new ArrayList<>();
        Map<String, List<String>> joinsToForks = new HashMap<>();
        Set<String> openGateways = new HashSet<>();
        Set<String> closeGateways = new HashSet<>();
        String event = "definitions";
        Set<String> processIds = new LinkedHashSet<>();
        Set<String> messageFlowsContainParticipant = new HashSet<>();
        Set<String> messageFlows = new HashSet<>();
        Set<String> participantIds = new HashSet<>();
        Integer startCount = 0;
        Integer laneCount = 0;
        for (int i = 0; i < elements.getLength(); i++) {
            Node node = elements.item(i);
            if (node.getNodeType() == Node.ELEMENT_NODE) {
                Element element = (Element) node;
                String tagName =
                        element.getTagName().contains(":")
                                ? element.getTagName().split(":")[1]
                                : element.getTagName();
                if (tagName.equals("messageFlow")) {
                    if (element.getAttribute("sourceRef").isEmpty()
                            || element.getAttribute("targetRef").isEmpty()) {
                        throw new IncompleteBpmnException(
                                "The bpnm Diagram is Incomplete : Missing Source and Target for messageFlows");
                    }
                    messageFlowsContainParticipant.add(
                            element.getAttribute("sourceRef") + ":" + element.getAttribute("targetRef"));
                }
                if (tagName.equals("process")) {
                    processIds.add(element.getAttribute("id"));
                }
                if (tagName.equals("participant")) {
                    participantIds.add(element.getAttribute("id"));
                }

            }
        }
        if (processIds.isEmpty()) {
            throw new EmptyBPMNFileException(ERROR_MESSAGE_EMPTY_BPMN);
        }
        messageFlowsContainParticipant.stream()
                .filter(
                        msgF -> {
                            String[] msFSplit = msgF.split(":");
                            return participantIds.stream()
                                    .noneMatch(part -> msFSplit[0].equals(part) || msFSplit[1].equals(part));
                        })
                .forEach(messageFlows::add);
        String processId = null;
        if (processIds.size() > 1) {
            JSONArray forkJoinArray = new JSONArray();
            forkJoinArray.put(Fork.createFork("lanes_id", "lane_fork"));
            forkJoinArray.put(Join.createJoin("lane_join", new ArrayList<>()));
            jsonData.put(TASKS, forkJoinArray);

        }

        String pid = null;
        LaneErrorCase laneErrorCase = new LaneErrorCase();
        int laneSetCount = 0;
        Map<String, LaneErrorCase> laneMap = new HashMap<>();
        for (int i = 0; i < elements.getLength(); i++) {
            Node node = elements.item(i);
            if (node.getNodeType() == Node.ELEMENT_NODE) {
                Element element = (Element) node;

                String tagName =
                        element.getTagName().contains(":")
                                ? element.getTagName().split(":")[1]
                                : element.getTagName();
                if (tagName.equals("process")) {
                    if (pid == null) {
                        pid = element.getAttribute("id");
                    }
                    if (!pid.equals(element.getAttribute("id"))) {
                        laneErrorCase.setLaneCount(laneCount);
                        laneErrorCase.setStartEventCount(startCount);
                        laneErrorCase.setLaneSetCount(laneSetCount);
                        laneMap.put(pid, laneErrorCase);
                        pid = element.getAttribute("id");
                        startCount = 0;
                        laneCount = 0;
                        laneSetCount = 0;

                    }
                }
                if (pid != null) {

                    if (tagName.equals("startEvent")) {
                        startCount++;
                    }
                    if (tagName.equals("lane")) {
                        laneCount++;
                    }
                    if (tagName.equals("laneSet")) {
                        laneSetCount++;
                    }

                }
            }
        }

        for (Map.Entry<String, LaneErrorCase> maV : laneMap.entrySet()) {
            if (maV.getValue().getLaneCount() != 0
                    && maV.getValue().getLaneCount() != maV.getValue().getStartEventCount()) {
                throw new SequentialLaneNotSupportedException("Sequential Lanes are Not Supported");
            }

        }

        if (processIds.size() == 1 && laneCount > 1) {
            throw new SequentialLaneNotSupportedException("Sequential Lanes are Not Supported");
        }
        outerLoop:
        for (String pId : processIds) {

            for (int i = 0; i < elements.getLength(); i++) {
                Node node = elements.item(i);
                if (node.getNodeType() == Node.ELEMENT_NODE) {
                    Element element = (Element) node;
                    if (duplicateChecking.contains(element.getAttribute("id"))) {
                        continue;
                    } else {
                        if (element.getTagName().startsWith("bpmn")
                                || element.getTagName().startsWith("bpmn2")) {
                            if (event.endsWith(EVENT_DEFINITION)
                                    && element.getTagName().split(":")[1].endsWith(EVENT_DEFINITION)) {
                                continue;
                            } else if (event.equals(SUBPROCESS)
                                    && element.getTagName().split(":")[1].endsWith(EVENT_DEFINITION)) {
                                continue;
                            } else if (event.equals("transaction")
                                    && element.getTagName().split(":")[1].endsWith(EVENT_DEFINITION)) {
                                continue;
                            }
                        } else {
                            if (event.endsWith(EVENT_DEFINITION)
                                    && element.getTagName().endsWith(EVENT_DEFINITION)) {
                                continue;
                            } else if (event.equals(SUBPROCESS)
                                    && element.getTagName().endsWith(EVENT_DEFINITION)) {
                                continue;
                            } else if (event.equals("transaction")
                                    && element.getTagName().endsWith(EVENT_DEFINITION)) {
                                continue;
                            }
                        }
                    }

                    String tagName =
                            element.getTagName().contains(":")
                                    ? element.getTagName().split(":")[1]
                                    : element.getTagName();
                    if (tagName.equals("process")
                            && processId == null
                            && pId.equals(element.getAttribute("id"))) {
                        processId = element.getAttribute("id");
                    } else if (tagName.equals("process")
                            && processId != null
                            && !pId.equals(element.getAttribute("id"))) {
                        processId = null;
                        break;
                    }
                    if (processId != null) {
                        switch (tagName) {
                            case "startEvent":
                                event = tagName;
                                if (ErrorChecking.unlinkedStart(element)) {
                                    throw new UnlinkedStartEventException("Unlinked start event found");
                                }
                                String subType1 = SubTypeSelection.processingSubType(element);
                                Map<String, String> camundaKeyMap =
                                        Stream.of(CamundaKeys.values())
                                                .filter(z -> !element.getAttribute(z.getKey()).isEmpty())
                                                .collect(
                                                        Collectors.toMap(
                                                                CamundaKeys::getKey, z -> element.getAttribute(z.getKey())));
                                BPMNElement bpStart =
                                        new BPMNElement.Builder(
                                                element.getAttribute("id"),
                                                element.getAttribute("name").isEmpty()
                                                        ? subType1 + "Start"
                                                        : element.getAttribute("name"),
                                                tagName)
                                                .subType(subType1)
                                                .variables(camundaKeyMap)
                                                .build();
                                if ("timer".equals(subType1)) {
                                    if (timerEventTypeProcessing(element) == null) {
                                        String formattedDate = ZonedDateTime.now(ZoneOffset.UTC)
                                                .format(DateTimeFormatter.ofPattern(DATE_PATTERN));
                                        bpStart.setCondition(formattedDate);
                                        throw new RuntimeException(ERROR_MESSAGE_TIMER_START + element.getAttribute("id"));
                                    } else {
                                        try {
                                            String time = timerEventProcessing(element);
                                            ZonedDateTime originalTime = ZonedDateTime.parse(time);
                                            bpStart.setCondition(originalTime.toString());
                                        } catch (DateTimeParseException e) {
                                            String formattedDate = ZonedDateTime.now(ZoneOffset.UTC)
                                                    .format(DateTimeFormatter.ofPattern(DATE_PATTERN));
                                            bpStart.setCondition(formattedDate);
                                            throw new RuntimeException(
                                            ERROR_MESSAGE_TIMER_START_INVALID_TIME + element.getAttribute("id"));
                                        }
                                    }
                                }
                                if (SIGNAL.equals(subType1)) {
                                    String refName = SubTypeSelection.signalEventTypeProcessing(element);
                                    if (refName.isEmpty()) {
                                        throw new RefNameRequiredException("Ref Name required for signal start event");
                                    }
                                    bpStart.setEventName(refName);
                                }
                                if (startEventId != null) {
                                    throw new MultipleStartEventException(ERROR_MESSAGE_MULTIPLE_START);
                                }
                                startEventId = element.getAttribute("id");
                                duplicateChecking.add(startEventId);

                                bpStart.setIncoming(InclusiveGateway.countIncomingGateway(element));
                                elementTaskMaps.put(element.getAttribute("id"), bpStart);

                                break;

                            case "userTask", "receiveTask", "businessRuleTask", "task", "manualTask":
                                if (element.getAttribute(IS_FOR_COMPENSATION).isEmpty()) {
                                    if (!element.getTagName().split(":")[0].equals("zeebe")) {
                                        if (ErrorChecking.unlinkedTasks(element)) {
                                            throw new UnlinkedTasksException(UNLINKED_TASK_FOUND + element.getAttribute("id"));
                                        }
                                        if (ErrorChecking.multipleJoiningTasks(element)) {
                                            throw new MultipleJoiningTaskException(ERROR_MESSAGE_MULTIPLE_JOIN_TASK + element.getAttribute("id"));
                                        }
                                    }
                                }
                                String taskName = element.getAttribute("name");
                                if (taskName.isEmpty() && !element.getTagName().split(":")[0].equals("zeebe")) {
                                    taskName = tagName + AUTO_GENERATED + i;
                                    throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
//                                    logger.info("name is missing for Task type  :{}", tagName);
//                                    errorMessageArray.add(ERROR_MESSAGE_NAME_MISSING_TASK + tagName + ": " + element.getAttribute("id"));
                                }

                                event = tagName;
                                if (!element.getAttribute("id").isEmpty()) {
                                    duplicateChecking.add(element.getAttribute("id"));
                                    elementTaskMaps.put(
                                            element.getAttribute("id"),
                                            new BPMNElement.Builder(
                                                    element.getAttribute("id"), taskName, tagName)
                                                    .incoming(InclusiveGateway.countIncomingGateway(element))
                                                    .build());
                                }
                                break;
                            case "inclusiveGateway", "complexGateway":
                                if (ErrorChecking.unlinkedTasks(element)) {
                                    throw new UnlinkedTasksException(ERROR_MESSAGE_UNLINKED_INCLUSIVE_GATEWAY + element.getAttribute("id"));
                                }
                                event = tagName;
                                BPMNElement inclusiveGatewayBpmnElement = new BPMNElement.Builder(
                                        element.getAttribute("id"), element.getAttribute("name"), tagName)
                                        .incoming(InclusiveGateway.countIncomingGateway(element))
                                        .build();
                                if (InclusiveGateway.checkIncomingGateway(element)) {
                                    inclusiveGatewayBpmnElement.setSubType("fork");
                                    openGateways.add(element.getAttribute("id"));
                                } else {
                                    closeGateways.add(element.getAttribute("id"));
                                    inclusiveGatewayBpmnElement.setSubType("join");
                                }
                                duplicateChecking.add(element.getAttribute("id"));
                                elementTaskMaps.put(element.getAttribute("id"), inclusiveGatewayBpmnElement);

                                break;

                            case "serviceTask":
                                if (element.getAttribute(IS_FOR_COMPENSATION).isEmpty()) {
                                    if (ErrorChecking.unlinkedTasks(element)) {
                                        throw new UnlinkedTasksException((ERROR_MESSAGE_UNLINKED_SERVICE_TASK + element.getAttribute("id")));
                                    }
                                }
                                if (ErrorChecking.multipleJoiningTasks(element)) {
                                    throw new MultipleJoiningTaskException(ERROR_MESSAGE_MULTIPLE_JOIN_SERVICE_TASK + element.getAttribute("id"));
                                }
                                if (element.getAttribute("name").isEmpty()) {
                                    element.setAttribute("name", tagName + AUTO_GENERATED + i);
                                    throw new NameRequiredException(NAME_REQUIRED_FOR + tagName + " : " + element.getAttribute("id"));
                                }
                                event = tagName;
                                duplicateChecking.add(element.getAttribute("id"));
                                processServiceTask(elementTaskMaps, element, tagName);

                                break;
                            case "exclusiveGateway":
                                if (ErrorChecking.unlinkedTasks(element)) {
                                    throw new UnlinkedTasksException(ERROR_MESSAGE_UNLINKED_EXCLUSIVE_GATEWAY + element.getAttribute("id"));
                                }
                                event = tagName;
                                BPMNElement exclusiveGatewayBpmnElement = new BPMNElement.Builder(
                                        element.getAttribute("id"),
                                        element.getAttribute("name"),
                                        "exclusiveGateway")
                                        .build();

                                if (InclusiveGateway.checkIncomingGateway(element)) {
                                    if (!element.getAttribute("default").isEmpty()) {
                                        exclusiveGatewayBpmnElement.setGatewayDefaultFlag(true);
                                    }
                                    exclusiveGatewayBpmnElement.setSubType("fork");
                                    openGateways.add(element.getAttribute("id"));
                                } else {
                                    exclusiveGatewayBpmnElement.setSubType("join");
                                    closeGateways.add(element.getAttribute("id"));
                                }
                                exclusiveGatewayBpmnElement.setIncoming(InclusiveGateway.countIncomingGateway(element));
                                elementTaskMaps.put(element.getAttribute("id"), exclusiveGatewayBpmnElement);

                                break;
                            case "scriptTask":
                                if (element.getAttribute(IS_FOR_COMPENSATION).isEmpty()) {
                                    if (ErrorChecking.unlinkedTasks(element)) {
                                        throw new UnlinkedTasksException((ERROR_MESSAGE_UNLINKED_SCRIPT_TASK + element.getAttribute("id")));
                                    }
                                }
                                if (ErrorChecking.multipleJoiningTasks(element)) {
                                    throw new MultipleJoiningTaskException((ERROR_MESSAGE_MULTIPLE_JOIN_SCRIPT_TASK + element.getAttribute("id")));
                                }
                                if (element.getAttribute("name").isEmpty()) {
                                    element.setAttribute("name", tagName + AUTO_GENERATED + i);
                                    throw new NameRequiredException(NAME_REQUIRED_FOR + tagName + ": " + element.getAttribute("id"));
                                }
                                event = tagName;
                                duplicateChecking.add(element.getAttribute("id"));
                                String script = getScriptFromScriptTask(element);
                                elementTaskMaps.put(element.getAttribute("id"), new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name"), tagName).script(script).incoming(InclusiveGateway.countIncomingGateway(element)).build());
                                break;
                            case "boundaryEvent":
                                boolean boundTypeError = false;
                                if (element.getAttribute("name").isEmpty()) {
                                    boundTypeError = true;
                                    throw new NameRequiredException(NAME_REQUIRED_FOR + tagName + ": " + element.getAttribute("id"));
                                }
                                event = tagName;
                                duplicateChecking.add(element.getAttribute("id"));
                                flows.put(element.getAttribute("id"), new String[]{element.getAttribute("attachedToRef"), element.getAttribute("id")});
                                List<Map<String, String>> attachedTasks =
                                        findNextTasks(doc, element.getAttribute("attachedToRef"));

                                attachedTasks.stream().map(x -> x.get("id")).toList();

                                Map<String, String> compensationTaskDetails = new HashMap<>();
                                String cancelActivity = element.getAttribute("cancelActivity");
                                boolean interruptingFlag = "true".equals(cancelActivity) || cancelActivity.isEmpty();
                                NodeList childNodes = element.getChildNodes();
                                for (int j = 0; j < childNodes.getLength(); j++) {
                                    Node childNode = childNodes.item(j);
                                    if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                                        Element childElement = (Element) childNode;
                                        String childTagName =
                                                childElement.getTagName().contains(":")
                                                        ? childElement.getTagName().split(":")[1]
                                                        : childElement.getTagName();
                                        String condition =
                                                BoundaryEventUtil.processConditionalEventDefinition(childElement);

                                        String time = null;
                                        String refName = null;
                                        BPMNError errorDetails = new BPMNError();
                                        if ("errorEventDefinition".equals(childTagName)) {
                                            if (boundTypeError) {
                                                element.setAttribute("name", "Error_" + tagName + AUTO_GENERATED + i);
                                            }
                                            errorDetails = findErrorDetails(doc, childElement.getAttribute("errorRef"), new String[]{"bpmn:error", "bpmn2:error"}, "errorCode");
                                        }
                                        if ("escalationEventDefinition".equals(childTagName)) {
                                            if (boundTypeError) {
                                                element.setAttribute("name", "Escalation_" + tagName + AUTO_GENERATED + i);
                                            }
                                            errorDetails = findErrorDetails(doc, childElement.getAttribute("escalationRef"), new String[]{"bpmn:escalation", "bpmn2:escalation"}, "escalationCode");
                                        }
                                        if ("compensateEventDefinition".equals(childTagName)) {
                                            if (boundTypeError) {
                                                element.setAttribute("name", "Compensate_" + tagName + AUTO_GENERATED + i);
                                            }
                                            compensationTaskDetails = findCompensationTaskDetails(doc, element.getAttribute("id"));
                                        }
                                        if ("cancelEventDefinition".equals(childTagName)) {
                                            if (boundTypeError) {
                                                element.setAttribute("name", "Cancel_" + tagName + AUTO_GENERATED + i);
                                            }
                                            String outgoingFlowId = getOutgoingFlowId(element);
                                            compensationTaskDetails = findTaskByIncomingFlowId(doc, outgoingFlowId);
                                        }
                                        String timeType = null;
                                        if ("timerEventDefinition".equals(childTagName)) {
                                            if (boundTypeError) {
                                                element.setAttribute("name", "Timer_" + tagName + AUTO_GENERATED + i);
                                            }
                                            if (interruptingFlag) {
                                                condition = element.getAttribute("attachedToRef");
                                                NodeList timerChildNodes = childElement.getChildNodes();
                                                timeType = timerEventTypeProcessing(element);
                                                if (timeType == null) {
                                                    time = "10";
                                                    throw new RuntimeException(ERROR_MESSAGE_TIMER_BOUNDARY_INTERRUPTING_MISSING_TIME_AND_TYPE + element.getAttribute("id"));

                                                } else if (timeType.equals(TIME_DATE)) {
                                                    time = "10";
                                                    throw new RuntimeException(ERROR_MESSAGE_TIMER_BOUNDARY_INTERRUPTING_WRONG_TYPE + element.getAttribute("id"));

                                                } else if (timeType.equals(TIME_DURATION)) {
                                                    if (getTimeDuration(timerChildNodes) == null) {
                                                        time = "10";
                                                        throw new RuntimeException(ERROR_MESSAGE_TIMER_BOUNDARY_INTERRUPTING_MISSING_TIME + element.getAttribute("id"));
                                                    } else if (Objects.equals(getTimeDuration(timerChildNodes), "invalid")) {
                                                        time = "10";
                                                        throw new RuntimeException(ERROR_MESSAGE_TIMER_BOUNDARY_INTERRUPTING_INVALID_TIME_FORMAT + element.getAttribute("id"));
                                                    } else {
                                                        time = getTimeDuration(timerChildNodes);
                                                    }
                                                }

                                            } else {
                                                condition = element.getAttribute("attachedToRef");
                                                if (timerEventTypeProcessing(element) == null) {
                                                    time = TEN_SECONDS;
                                                    timeType = TIME_DURATION;
                                                    throw new RuntimeException(ERROR_MESSAGE_TIMER_BOUNDARY_NON_INTERRUPTING_MISSING_TIME_AND_TYPE + element.getAttribute("id"));
                                                } else if (timerEventProcessing(element) == null || timerEventProcessing(element).isEmpty()) {
                                                    timeType = timerEventTypeProcessing(element);
                                                    if (timeType.equals(TIME_DATE)) {
                                                        time = ZonedDateTime.now(ZoneOffset.UTC)
                                                                .format(DateTimeFormatter.ofPattern(DATE_PATTERN));
                                                        throw new RuntimeException((ERROR_MESSAGE_TIMER_BOUNDARY_NON_INTERRUPTING_MISSING_TIME + element.getAttribute("id")));
                                                    } else if (timeType.equals(TIME_DURATION)) {
                                                        time = TEN_SECONDS;
                                                        throw new RuntimeException((ERROR_MESSAGE_TIMER_BOUNDARY_NON_INTERRUPTING_MISSING_TIME_DURATION + element.getAttribute("id")));
                                                    }
                                                } else {
                                                    timeType = timerEventTypeProcessing(element);
                                                    if (timeType.equals(TIME_DATE)) {
                                                        try {
                                                            String time1 = timerEventProcessing(element);
                                                            ZonedDateTime originalTime = ZonedDateTime.parse(time1);
                                                            time = String.valueOf(originalTime);
                                                        } catch (DateTimeParseException e) {
                                                            time = ZonedDateTime.now(ZoneOffset.UTC)
                                                                    .format(DateTimeFormatter.ofPattern(DATE_PATTERN));
                                                            throw new RuntimeException(ERROR_MESSAGE_TIMER_BOUNDARY_NON_INTERRUPTING_TIME_INVALID_FORMAT + element.getAttribute("id"));
                                                        }

                                                    } else if (timeType.equals(TIME_DURATION))
                                                        time = timerEventProcessing(element);
                                                }
                                            }

                                        }
                                        if ("signalEventDefinition".equals(childTagName)) {
                                            if (boundTypeError) {
                                                element.setAttribute("name", "Signal_" + tagName + AUTO_GENERATED + i);
                                            }
                                        }
                                        elementTaskMaps.put(element.getAttribute("id"), new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name"), tagName).condition(condition).interruptingFlag(interruptingFlag).subType(childTagName).attachedToRef(attachedTasks).error(errorDetails).variables(compensationTaskDetails).script(time).timeType(timeType).incoming(InclusiveGateway.countIncomingGateway(element)).build());
                                    }
                                }
                                break;
                            case "subProcess":
                                if (ErrorChecking.unlinkedTasks(element)) {
                                    throw new UnlinkedTasksException((ERROR_MESSAGE_UNLINKED_SUBPROCESS + element.getAttribute("id")));
                                }
                                if (ErrorChecking.multipleJoiningTasks(element)) {
                                    throw new MultipleJoiningTaskException((ERROR_MESSAGE_MULTIPLE_JOIN_SUB_PROCESS + element.getAttribute("id")));
                                }
                                if (element.getAttribute("name").isEmpty()) {
                                    element.setAttribute("name", tagName + AUTO_GENERATED + i);
                                    throw new NameRequiredException(NAME_REQUIRED_FOR + tagName + ": " + element.getAttribute("id"));
                                }
                                event = tagName;
                                elementTaskMaps.put(element.getAttribute("id"), new BPMNElement.Builder(element.getAttribute("id"), "subProcess_" + element.getAttribute("id"), tagName).incoming(InclusiveGateway.countIncomingGateway(element)).build());
                                NodeList subProcessChildNodes = element.getChildNodes();
                                //TODO check this
                                SubProcessElement subProcessElement1 = SubProcessService.processingSubProcess(unsupportedTasks, subProcessChildNodes, element.getAttribute("id"), folderPath, doc, timeZone, messageFlows, false);
                                duplicateChecking.addAll(subProcessElement1.getDuplicates());
                                break;
                            case "callActivity":
                                if (ErrorChecking.unlinkedTasks(element)) {
                                    throw new UnlinkedTasksException((ERROR_MESSAGE_UNLINKED_CALL_ACTIVITY + element.getAttribute("id")));
                                }
                                if (ErrorChecking.multipleJoiningTasks(element)) {
                                    throw new MultipleJoiningTaskException(ERROR_MESSAGE_MULTIPLE_JOIN_CALL_ACTIVITY + element.getAttribute("id"));
                                }
                                if (element.getAttribute("name").isEmpty()) {
                                    element.setAttribute("name", tagName + AUTO_GENERATED + i);
                                    throw new NameRequiredException(NAME_REQUIRED_FOR  + tagName + ": " + element.getAttribute("id"));
                                }
                                event = tagName;
                                duplicateChecking.add(element.getAttribute("id"));
                                elementTaskMaps.put(element.getAttribute("id"), new BPMNElement.Builder(element.getAttribute("id"), "callActivity_" + element.getAttribute("id"), tagName).incoming(InclusiveGateway.countIncomingGateway(element)).build());
                                break;
                            case "transaction":
                                if (ErrorChecking.unlinkedTasks(element)) {
                                    throw new UnlinkedTasksException(ERROR_MESSAGE_UNLINKED_TRANSACTION + element.getAttribute("id"));
                                }
                                if (ErrorChecking.multipleJoiningTasks(element)) {
                                    throw new UnlinkedTasksException(ERROR_MESSAGE_MULTIPLE_JOIN_CALL_TRANSACTION + element.getAttribute("id"));
                                }
                                if (element.getAttribute("name").isEmpty()) {
                                    element.setAttribute("name", tagName + AUTO_GENERATED + i);
                                    throw new NameRequiredException((NAME_REQUIRED_FOR + tagName + ": " + element.getAttribute("id")));
                                }
                                event = tagName;
                                elementTaskMaps.put(element.getAttribute("id"), new BPMNElement.Builder(element.getAttribute("id"), "transaction_" + element.getAttribute("id"), tagName).incoming(InclusiveGateway.countIncomingGateway(element)).build());
                                NodeList subProcessChildNodes1 = element.getChildNodes();
                                //TODO check this
                                SubProcessElement subProcessElement2 = SubProcessService.processingSubProcess(unsupportedTasks, subProcessChildNodes1, element.getAttribute("id"), folderPath, doc, timeZone, messageFlows, false);
                                duplicateChecking.addAll(subProcessElement2.getDuplicates());
                                break;
                            case "sendTask":
                                if (element.getAttribute(IS_FOR_COMPENSATION).isEmpty()) {
                                    if (ErrorChecking.unlinkedTasks(element)) {
                                        throw new UnlinkedTasksException((ERROR_MESSAGE_UNLINKED_SEND_TASK + element.getAttribute("id")));
                                    }
                                }
                                if (ErrorChecking.multipleJoiningTasks(element)) {
                                    throw new UnlinkedTasksException(ERROR_MESSAGE_MULTIPLE_JOIN_CALL_SEND_TASK + element.getAttribute("id"));
                                }
                                if (element.getAttribute("name").isEmpty()) {
                                    element.setAttribute("name", tagName + AUTO_GENERATED + i);
                                    throw new NameRequiredException((NAME_REQUIRED_FOR + tagName + ": " + element.getAttribute("id")));
                                }
                                event = tagName;
                                duplicateChecking.add(element.getAttribute("id"));
                                NodeList sendTaskChildNodes = element.getChildNodes();
                                Map<String, String> inputParameters = new HashMap<>();

                                for (int j = 0; j < sendTaskChildNodes.getLength(); j++) {
                                    Node childNode = sendTaskChildNodes.item(j);
                                    if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                                        Element childElement = (Element) childNode;
                                        String ch = ProcessingChildXML.xmlSplitByColon(childElement.getTagName());

                                        if (ch != null && ch.equals("extensionElements")) {
                                            NodeList extensionElementsChildNodes = childNode.getChildNodes();
                                            inputParameters = ProcessingChildXML.getHttpParameterValues(extensionElementsChildNodes);
                                        }
                                    }
                                }
                                BPMNElement element1 = new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name"), tagName).incoming(InclusiveGateway.countIncomingGateway(element)).build();
                                element1.setHttpTasks(inputParameters);

                                elementTaskMaps.put(element.getAttribute("id"), element1);

                                break;
                            case "endEvent":
                                if (ErrorChecking.multipleJoiningTasks(element)) {
                                    throw new MultipleJoiningTaskException(ERROR_MESSAGE_MULTIPLE_JOIN_CALL_END_TASK + element.getAttribute("id"));
                                }
                                event = tagName;
                                duplicateChecking.add(element.getAttribute("id"));
                                String subType = SubTypeSelection.processingSubType(element);
                                String refName = null;
                                if (SIGNAL.equals(subType)) {
                                    refName = SubTypeSelection.signalEventTypeProcessing(element);
                                    if (refName.isEmpty()) {
                                        refName = "Signal_refname_" + tagName + AUTO_GENERATED + i;
                                        throw new NameRequiredException((NAME_REQUIRED_FOR + element.getAttribute("id")));
                                    }
                                }

                                elementTaskMaps.put(element.getAttribute("id"), new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name").isEmpty() ? subType + "End" : element.getAttribute("name"), tagName).subType(subType).incoming(InclusiveGateway.countIncomingGateway(element)).eventName(refName).build());
                                break;

                            case "multiInstanceLoopCharacteristics":
                                event = tagName;
                                String parent = element.getParentNode().getNodeName();
                                String cleanParent = parent.replaceAll("^(bpmn2?:)", "").trim();
                                List<Map<String, Object>> inputCollection = getInputCollection(element);
                                String id = element.getParentNode().getAttributes().item(0).getNodeValue();
                                String name = element.getParentNode().getAttributes().item(1).getNodeValue();
                                if (!inputCollection.isEmpty()) {
                                    elementTaskMaps.put(id, new BPMNElement.Builder(id, name, "multiInstanceLoopCharacteristics").inputCollection(inputCollection).subType(cleanParent).incoming(InclusiveGateway.countIncomingGateway(element)).build());
                                }
                                break;
                            case "parallelGateway":
                                if (ErrorChecking.unlinkedTasks(element)) {
                                   throw new UnlinkedTasksException(ERROR_MESSAGE_UNLINKED_PARALLEL_GATEWAY + element.getAttribute("id"));
                                }
                                event = tagName;
                                duplicateChecking.add(element.getAttribute("id"));
                                BPMNElement parallelGatewayBpmnElement = new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name"), tagName).build();
                                if (InclusiveGateway.checkIncomingGateway(element)) {
                                    parallelGatewayBpmnElement.setSubType("fork");
                                    openGateways.add(element.getAttribute("id"));
                                } else {
                                    parallelGatewayBpmnElement.setSubType("join");
                                    closeGateways.add(element.getAttribute("id"));
                                }
                                parallelGatewayBpmnElement.setIncoming(InclusiveGateway.countIncomingGateway(element));
                                elementTaskMaps.put(element.getAttribute("id"), parallelGatewayBpmnElement);
                                break;
                            case "intermediateCatchEvent":
                                if (ErrorChecking.unlinkedTasks(element)) {
                                    throw new UnlinkedTasksException((ERROR_MESSAGE_UNLINKED_INTERMEDIATE_CATCH_EVENT + element.getAttribute("id")));
                                }
                                if (ErrorChecking.multipleJoiningTasks(element)) {
                                    throw new MultipleJoiningTaskException(ERROR_MESSAGE_MULTIPLE_JOIN_INTERMEDIATE_CATCH + element.getAttribute("id"));
                                }
                                String subTypeIntermediateCatch = SubTypeSelection.processingSubType(element);
                                if (element.getAttribute("name").isEmpty()) {
                                    element.setAttribute("name", subTypeIntermediateCatch + "_" + tagName + AUTO_GENERATED + i);
                                    throw new NameRequiredException(NAME_REQUIRED_FOR + tagName + ": " + element.getAttribute("id"));
                                }
                                event = tagName;
                                String intermediateCondition = IntermediateEventUtil.getConditionFromIntermediateCatchEvent(element);
                                BPMNElement bpInter = new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name").isEmpty() ? subTypeIntermediateCatch + "IntermediateCatch" : element.getAttribute("name"), tagName).subType(subTypeIntermediateCatch).condition(intermediateCondition).build();
                                if ("timer".equals(subTypeIntermediateCatch)) {
                                    if (timerEventTypeProcessing(element) == null) {
                                        bpInter.setTimeDuration(TEN_SECONDS);
                                        bpInter.setTimeType(TIME_DURATION);
                                        throw new TimerException(ERROR_MESSAGE_TIMER_BOUNDARY_INTERMEDIATE_MISSING_TIME_AND_TYPE + element.getAttribute("id"));
                                    } else if (timerEventProcessing(element) == null || timerEventProcessing(element).isEmpty()) {
                                        String type = timerEventTypeProcessing(element);
                                        bpInter.setTimeType(type);
                                        if (type.equals(TIME_DATE)) {
                                            String formattedDate = ZonedDateTime.now(ZoneOffset.UTC)
                                                    .format(DateTimeFormatter.ofPattern(DATE_PATTERN));
                                            bpInter.setTimeDuration(formattedDate);
                                            throw new TimerException((ERROR_MESSAGE_TIMER_INTERMEDIATE_CATCH_TIME_MISSING_TIME_DATE + element.getAttribute("id")));
                                        } else if (type.equals(TIME_DURATION)) {
                                            bpInter.setTimeDuration(TEN_SECONDS);
                                            throw new TimerException((ERROR_MESSAGE_TIMER_INTERMEDIATE_CATCH_TIME_MISSING_TIME_DURATION + element.getAttribute("id")));
                                        }
                                    } else {
                                        String type = timerEventTypeProcessing(element);
                                        if (type.equals(TIME_DATE)) {
                                            try {
                                                String time = timerEventProcessing(element);
                                                ZonedDateTime originalTime = ZonedDateTime.parse(time);
                                                bpInter.setTimeDuration(originalTime.toString());
                                                bpInter.setTimeType(type);
                                            } catch (DateTimeParseException e) {
                                                String formattedDate = ZonedDateTime.now(ZoneOffset.UTC)
                                                        .format(DateTimeFormatter.ofPattern(DATE_PATTERN));
                                                bpInter.setTimeDuration(formattedDate);
                                                bpInter.setTimeType(type);
                                                throw new TimerException((ERROR_MESSAGE_TIMER_INTERMEDIATE_CATCH_TIME_INVALID_FORMAT + element.getAttribute("id")));
                                            }
                                        } else {
                                            bpInter.setTimeDuration(timerEventProcessing(element));
                                            bpInter.setTimeType(timerEventTypeProcessing(element));
                                        }
                                    }
                                }

                                bpInter.setIncoming(InclusiveGateway.countIncomingGateway(element));
                                elementTaskMaps.put(element.getAttribute("id"), bpInter);
                                break;

                            case "intermediateThrowEvent":
                                if (ErrorChecking.unlinkedTasks(element)) {
                                    throw new UnlinkedTasksException((ERROR_MESSAGE_UNLINKED_INTERMEDIATE_THROW_EVENT + element.getAttribute("id")));
                                }
                                if (ErrorChecking.multipleJoiningTasks(element)) {
                                    throw new MultipleJoiningTaskException(ERROR_MESSAGE_MULTIPLE_JOIN_INTERMEDIATE_THROW + element.getAttribute("id"));
                                }
                                String subTypeIntermediateThrow = SubTypeSelection.processingSubType(element);
                                if (element.getAttribute("name").isEmpty()) {
                                    element.setAttribute("name", subTypeIntermediateThrow + "_" + tagName + AUTO_GENERATED + i);
                                    throw new NameRequiredException(NAME_REQUIRED_FOR + tagName + ": " + element.getAttribute("id"));
                                }
                                event = tagName;

                                if (subTypeIntermediateThrow.equals("compensate")) {
                                    String compensationTask = IntermediateThrowEvent.getCompensationTaskName(element);
                                    JSONArray inputParameterss = new JSONArray();
                                    inputParameterss.put(compensationTask);
                                    jsonData.put(INPUT_PARAMETERS, inputParameterss);
                                }
                                elementTaskMaps.put(element.getAttribute("id"), new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name").isEmpty() ? subTypeIntermediateThrow + "IntermediateThrow" : element.getAttribute("name"), tagName).subType(subTypeIntermediateThrow).incoming(InclusiveGateway.countIncomingGateway(element)).build());
                                break;

                            case "sequenceFlow":
                                event = tagName;
                                sequenceElements.add(element);
                                if (!element.getAttribute("sourceRef").isEmpty() && !element.getAttribute("targetRef").isEmpty()) {
                                    flows.put(element.getAttribute("id"), new String[]{element.getAttribute("sourceRef"), element.getAttribute("targetRef")});
                                }
                                break;
                            case "BPMNDiagram":
                                event = tagName;
                                i = elements.getLength();
                                break;
                            case "eventBasedGateway":
                                if (ErrorChecking.unlinkedTasks(element)) {
                                    throw new UnlinkedTasksException((ERROR_MESSAGE_UNLINKED_EVENT_BASED_GATEWAY + element.getAttribute("id")));
                                }
                                event = tagName;
                                BPMNElement eventBaseGatewayBpmnElement = new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name"), "eventBasedGateway").build();
                                if (InclusiveGateway.checkIncomingGateway(element)) {
                                    eventBaseGatewayBpmnElement.setSubType("fork");
                                    openGateways.add(element.getAttribute("id"));
                                } else {
                                    eventBaseGatewayBpmnElement.setSubType("join");
                                    closeGateways.add(element.getAttribute("id"));
                                }
                                eventBaseGatewayBpmnElement.setIncoming(InclusiveGateway.countIncomingGateway(element));
                                elementTaskMaps.put(element.getAttribute("id"), eventBaseGatewayBpmnElement);
                                break;

                            default:
                                Node parentNode = element.getParentNode();

                                if (parentNode.getNodeType() == Node.ELEMENT_NODE) {
                                    Element parentElement = (Element) parentNode;
                                    String parentTagName = parentElement.getTagName().contains(":") ? parentElement.getTagName().split(":")[1] : parentElement.getTagName();
                                    if (tagName.endsWith("EventDefinition")) {
                                        event = parentTagName;
                                    }
                                }
                                UnSupportedTasks.getUnsupportedTasks(unsupportedTasks, event, tagName);
                                break;
                        }
                    }
                }
            }

            if (!unsupportedTasks.isEmpty()) {
                String names = String.join(",", unsupportedTasks);
                names = names + " are not supported";
                throw new UnsupportedTaskException(names);
            }
            if (startEventId == null) {
                continue outerLoop;
            }
            Map<String, List<BPMNElement>> values = new HashMap<>();
            if (openGateways.size() != closeGateways.size()) {
                values = setGatewaysElement(flows, openGateways, closeGateways, joinsToForks, elementTaskMaps);
            }
            setOutgoingElement(flows, elementTaskMaps, boundaryDuplicateIds);

            List<String> errorFromSetCondition = SubProcessService.setConditionalElement(sequenceElements, elementTaskMaps);
            if (!errorFromSetCondition.isEmpty()) {
                //TODO throw error
                //errorMessageArray.addAll(errorFromSetCondition);
            }
            Set<String> visited = new HashSet<>();
            List<BPMNElement> sortedElements = new ArrayList<>();

            traverse(elementTaskMaps.get(startEventId), visited, sortedElements);
            if (processIds.size() == 1) {
                CreateJSONElement createJSONElement1 = createJSONData(sortedElements, folderPath, timeZone, values, messageFlows);
                jsonData.put(TASKS, createJSONElement1.getJsonArray());
                if (createJSONElement1.getErrorFromCreateJSONElements() != null) {
                    // TODO throw error
                    //errorMessageArray.addAll(createJSONElement1.getErrorFromCreateJSONElements());
                }
            } else {
                JSONArray tasksArray;
                if (jsonData.has(TASKS) && jsonData.get(TASKS) instanceof JSONArray) {
                    tasksArray = jsonData.getJSONArray(TASKS);
                } else {
                    tasksArray = new JSONArray();
                }

                JSONObject forkTask = null;

                for (int i = 0; i < tasksArray.length(); i++) {
                    JSONObject taskObject = tasksArray.getJSONObject(i);
                    if ("FORK_JOIN".equals(taskObject.optString("type"))) {
                        forkTask = taskObject;
                        break;
                    }
                }

                if (forkTask == null) {
                    forkTask = new JSONObject();
                    forkTask.put("name", "fork");
                    forkTask.put("taskReferenceName", "fork_ref");
                    forkTask.put(INPUT_PARAMETERS, new JSONObject());
                    forkTask.put("type", "FORK_JOIN");
                    forkTask.put("defaultCase", new JSONArray());
                    forkTask.put(FORK_TASKS, new JSONArray());
                    tasksArray.put(forkTask);
                }

                JSONArray forkTasksArray = forkTask.getJSONArray(FORK_TASKS);

                CreateJSONElement createJSONElement2 = createJSONData(sortedElements, folderPath, timeZone, values, messageFlows);

                forkTasksArray.put(createJSONElement2.getJsonArray());
                //TODO throw error ?
                //errorMessageArray.addAll(createJSONElement2.getErrorFromCreateJSONElements());
                forkTask.put(FORK_TASKS, forkTasksArray);

                jsonData.put(TASKS, tasksArray);
            }
            elementTaskMaps = new HashMap<>();
            flows = new LinkedHashMap<>();
            startEventId = null;
            duplicateChecking = new HashSet<>();
            boundaryDuplicateIds = new ArrayList<>();
            sequenceElements = new ArrayList<>();
            joinsToForks = new HashMap<>();
            openGateways = new HashSet<>();
            closeGateways = new HashSet<>();
            processId = null;
        }
        Path file2 = folderPath.resolve("workflow.json");
        Files.write(file2, jsonData.toString(2).getBytes());

    List<JSONObject> workflowsToImport = getJsonFileContents(folderPath);
    deleteDirectoryRecursively(folderPath);

    return workflowsToImport.stream().map(json -> json.toMap()).toList();
  }

  private void deleteDirectoryRecursively(Path directory) throws IOException {
    Files.walk(directory)
        .sorted((path1, path2) -> path2.compareTo(path1))
        .forEach(
            path -> {
              try {
                Files.delete(path);
              } catch (IOException e) {
                throw new UncheckedIOException(e);
              }
            });
  }

  public static List<JSONObject> getJsonFileContents(Path folderPath) {
    try {
      return Files.walk(folderPath)
          .filter(Files::isRegularFile)
          .filter(path -> path.toString().endsWith(".json"))
          .map(
              path -> {
                try {
                  // Read file contents as a string (using StandardCharsets.UTF_8)
                  return new JSONObject(Files.readString(path, StandardCharsets.UTF_8));
                } catch (IOException e) {
                  throw new UncheckedIOException(e);
                }
              })
          .collect(Collectors.toList());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public static Map<String, List<BPMNElement>> setGatewaysElement(
      Map<String, String[]> flows,
      Set<String> openGateways,
      Set<String> closeGateways,
      Map<String, List<String>> joinsToForks,
      Map<String, BPMNElement> elementTaskMaps) {
    Map<String, List<BPMNElement>> result = new HashMap<>();

        for (String openGatewayId : openGateways) {
            List<BPMNElement> elementsInsideGateway = new ArrayList<>();
            Queue<String> queue = new LinkedList<>();
            Set<String> visited = new HashSet<>();
            String closeGatewayId = null;

            queue.add(openGatewayId);

            while (!queue.isEmpty()) {
                String currentId = queue.poll();

                if (!visited.add(currentId)) {
                    continue;
                }

                if (closeGateways.contains(currentId)) {
                    closeGatewayId = currentId;
                    break;
                }

                if (elementTaskMaps.containsKey(currentId)) {
                    BPMNElement element = elementTaskMaps.get(currentId);
                    if (!openGateways.contains(currentId) && !closeGateways.contains(currentId)) {
                        elementsInsideGateway.add(element);
                    }
                }

                for (Map.Entry<String, String[]> flow : flows.entrySet()) {
                    String[] connection = flow.getValue();
                    if (connection[0].equals(currentId)) {
                        queue.add(connection[1]);
                    }
                }
            }

            if (closeGatewayId != null) {
                BPMNElement closeGatewayElement = elementTaskMaps.get(closeGatewayId);
                if (closeGatewayElement != null) {
                    elementsInsideGateway.add(closeGatewayElement); // Optionally include the close gateway element
                }
                result.put(openGatewayId, elementsInsideGateway);
            }
        }

        return result;
    }


    public static CreateJSONElement createJSONData(
            List<BPMNElement> sortedElements,
            Path folderPath,
            String timeZone,
            Map<String, List<BPMNElement>> values,
            Set<String> messageFlows)
            throws IOException {
        CreateJSONElement createJSONElement = new CreateJSONElement();
        List<String> errorMessageArrayCreateJSONData = new ArrayList<>();
        JSONArray jsonArray = new JSONArray();
        Set<String> removeId = new HashSet<>();
        int l = 0;  // Initialize the index manually
        Set<String> addedElementChecking = new HashSet<>();
        String lastGatewayElement = null;
        boolean doWhileFlag = false;
        boolean shouldBreak = false;
        while (l < sortedElements.size()) {
            BPMNElement element = sortedElements.get(l);
            if (addedElementChecking.add(element.getId())) {
                if (element.isWhileLoopStart()) {
                    doWhileFlag = true;
                }

                for (String mFlows : messageFlows) {
                    String[] mF = mFlows.split(":");
                    if (element.getId().equals(mF[0])) {
                        jsonArray.put(UpdateTask.createUpdateTask(mF[1], element.getName()));
                        break;
                    } else if (element.getId().equals(mF[1])) {
                        jsonArray.put(UpdateTask.createWaitTaskForUpdate(mF[1], element.getName()));
                        break;
                    }
                }

                switch (element.getType()) {
                    case "startEvent":
                        switch (element.getSubType()) {
                            case "timer":
                                jsonArray.put(StartEvent.createTimerStartEvent(element.getId(), element.getName(), element.getCondition(), timeZone));
                                break;
                            case "message":
                                jsonArray.put(StartEvent.createMessageStartEvent(element.getId(), element.getName()));
                                break;
                            case "conditional":
                                jsonArray.put(StartEvent.createConditionalStartEvent(element.getId(), element.getName()));
                                break;
                            case "signal":
                                jsonArray.put(StartEvent.createSignalStartEvent(element.getId(), element.getName(), element.getEventName()));
                                break;
                            case "script":
                                jsonArray.put(StartEvent.createInlineStartEvent(element.getId(), element.getName()));
                                break;

                            default:
//
                                break;
                        }

                        break;
                    case "businessRuleTask":
                        BusinessTaskHandler businessTaskHandler = new BusinessTaskHandler();
                        Map<String, Object> BusinessTaskDetails = new HashMap<>();
                        BusinessTaskDetails.put("TaskName", element.getName());
                        jsonArray.put(businessTaskHandler.createTask(element.getId(), BusinessTaskDetails));
                        break;


                    case "multiInstanceLoopCharacteristics":
                        // Generate the dynamic tasks result
                        JSONObject dynamicResult = createDynamicTasksJson(element);
                        JSONObject dynamicFork = DynamicFork.createDynamicFork(element, dynamicResult);
                        JSONObject dynamicJoin = Join.createJoin(element.getId(), Collections.emptyList());
                        jsonArray.put(dynamicFork);
                        jsonArray.put(dynamicJoin);
                        break;

                    case "parallelGateway":
                        if (element.getSubType().equals("fork")) {
                            // Create Fork
                            JSONObject parallelForkObject = Fork.createFork(element.getId(), element.getName());
                            JSONArray parallelTasks = new JSONArray();
                            List<BPMNElement> parallelOutgoing = element.getOutgoingElements();
                            for (BPMNElement outElements : parallelOutgoing) {
                                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outElements, addedElementChecking, folderPath, doWhileFlag, values, messageFlows, true);
                                parallelTasks.put(gatewaysDTO.getJsonArray());
                                errorMessageArrayCreateJSONData.addAll(gatewaysDTO.getErrorCases());
                            }
                            parallelForkObject.put(FORK_TASKS, parallelTasks);
                            jsonArray.put(parallelForkObject);
                            JSONObject joinJsonObject = Join.createJoin(element.getId(), Collections.emptyList());
                            jsonArray.put(joinJsonObject);
                            List<BPMNElement> bpmnElements = values.get(element.getId());
                            int singleJoin = 0;
                            final String joinGatewayId = lastGatewayElement;
                            for (Map.Entry<String, List<BPMNElement>> keys : values.entrySet()) {
                                if (keys.getValue().stream().map(BPMNElement::getId).anyMatch(x -> x.equals(joinGatewayId))) {
                                    singleJoin++;
                                }
                            }
                            if (singleJoin > 1) {
                                values.remove(element.getId());
                                for (BPMNElement bpmnElement : bpmnElements) {
                                    if ((bpmnElement.getId().equals(lastGatewayElement))) {
                                        List<BPMNElement> nextElements = bpmnElement.getOutgoingElements();
                                        for (BPMNElement bpmnElement1 : nextElements) {
                                            if (bpmnElements.stream().map(BPMNElement::getId).noneMatch(x -> x.equals(bpmnElement1.getId()))) {
                                                addedElementChecking.remove(lastGatewayElement);
                                                shouldBreak = true;
                                                break;
                                            }
                                        }
                                    }
                                    if (shouldBreak) {
                                        break;
                                    }
                                }
                            }
                            if (!shouldBreak) {
                                addedElementChecking.add(lastGatewayElement);
                            }
                        } else if (element.getSubType().equals("join")) {
                            addedElementChecking.add(lastGatewayElement);
                        }
                        break;
                    case "scriptTask":
                        Map<String, Object> taskDetails = new HashMap<>();
                        taskDetails.put("TaskName", element.getName());
                        taskDetails.put("value1", "");  // Example value1
                        taskDetails.put("value2", "");
                        taskDetails.put("expression", element.getScript());
                        InlineTaskHandler inlineTaskHandler = new InlineTaskHandler();
                        JSONObject inlineTaskJson = inlineTaskHandler.createTask(element.getId(), taskDetails);
                        jsonArray.put(inlineTaskJson);
                        createBoundaryEvent(element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
                        break;
                    case "task":
                        if (!containsElementReference(jsonArray, element.getId())) {
                            jsonArray.put(Task.createTask(element.getId(), element.getName()));

                        }
                        createBoundaryEvent(element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
                        break;

                    case "inclusiveGateway", "complexGateway":
                        List<String> joinRefs = new ArrayList<>();
                        if (element.getSubType().equals("fork")) {
                            JSONObject doWhileJsonObjecteinclusive = null;
                            if (doWhileFlag) {
                                doWhileJsonObjecteinclusive = DoWhile.createDoWhile(element.getId(), "DoWhile_" + element.getName());
                            }
                            JSONObject forkJsonObject = Fork.createFork(element.getId(), element.getName());
                            JSONArray forkTasksArray = new JSONArray();
                            List<BPMNElement> outgoingElements = element.getOutgoingElements();
                            int conditionCounter = 1;
                            for (BPMNElement outgoing : outgoingElements) {
                                if (outgoing.getCondition() == null || outgoing.getCondition().isEmpty()) {
                                    outgoing.setCondition(CONDITION + conditionCounter++);
                                    if (element.getType().equals("inclusiveGateway")) {
                                        //logger.info(CONDITION_BRANCH_MISSING_INCLUSIVE + "{}", element.getId());
                                       // errorMessageArrayCreateJSONData.add(CONDITION_BRANCH_MISSING_INCLUSIVE + element.getId());
                                        throw new CommonException(CONDITION_BRANCH_MISSING_INCLUSIVE + element.getId());
                                    } else {
                                     //   logger.info(CONDITION_BRANCH_MISSING_COMPLEX + "{}", element.getId());
                                        throw new CommonException((CONDITION_BRANCH_MISSING_COMPLEX + "{}" + element.getId()));
                                    }
                                }
                                JSONObject switchCaseJsonObject = SwitchCase.createSwitchCase(outgoing.getId(), "");
                                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, doWhileFlag, values, messageFlows, false);
                                errorMessageArrayCreateJSONData.addAll(gatewaysDTO.getErrorCases());
                                if (element.getType().equals("inclusiveGateway")) {
                                    switchCaseJsonObject.getJSONObject(DECISION_CASES).put(outgoing.getCondition(), gatewaysDTO.getJsonArray());
                                } else {
                                    switchCaseJsonObject.getJSONObject(DECISION_CASES).put(outgoing.getName(), gatewaysDTO.getJsonArray());
                                }
                                joinRefs.add(gatewaysDTO.getLastRef());
                                JSONArray switchTaskArray = new JSONArray();
                                switchTaskArray.put(switchCaseJsonObject);
                                lastGatewayElement = gatewaysDTO.getLastGatewayId();
                                if (doWhileFlag) {
                                    switchCaseJsonObject.getJSONObject(INPUT_PARAMETERS).put("switchCaseValue", "${workflow.variables.condition}");
                                }
                                forkTasksArray.put(switchTaskArray);
                            }
                            forkJsonObject.put(FORK_TASKS, forkTasksArray);
                            if (doWhileJsonObjecteinclusive != null) {
                                doWhileJsonObjecteinclusive.put("loopOver", new JSONArray().put(forkJsonObject).put(Join.createJoin(lastGatewayElement, joinRefs)));
                                String taskReferenceName = lastTaskRefName(jsonArray);
                                JSONObject variables = new JSONObject();
                                variables.put(CONDITION, "${" + taskReferenceName + ".output}");
                                JSONObject setVariableTaskExclusiveGateway = ServiceTask.createSetVariableTask("Set_Variables_" + element.getName(), variables);
                                jsonArray.put(setVariableTaskExclusiveGateway);
                                jsonArray.put(doWhileJsonObjecteinclusive);
                            } else {
                                jsonArray.put(forkJsonObject);
                                jsonArray.put(Join.createJoin(lastGatewayElement, joinRefs));
                            }
                            List<BPMNElement> bpmnElements = values.get(element.getId());
                            int singleJoin = 0;
                            final String joinGatewayId = lastGatewayElement;
                            for (Map.Entry<String, List<BPMNElement>> keys : values.entrySet()) {
                                if (keys.getValue().stream().map(BPMNElement::getId).anyMatch(x -> x.equals(joinGatewayId))) {
                                    singleJoin++;
                                }
                            }
                            if (singleJoin > 1) {
                                values.remove(element.getId());
                                for (BPMNElement bpmnElement : bpmnElements) {
                                    if ((bpmnElement.getId().equals(lastGatewayElement))) {
                                        List<BPMNElement> nextElements = bpmnElement.getOutgoingElements();
                                        for (BPMNElement bpmnElement1 : nextElements) {
                                            if (bpmnElements.stream().map(BPMNElement::getId).noneMatch(x -> x.equals(bpmnElement1.getId()))) {
                                                addedElementChecking.remove(lastGatewayElement);
                                                shouldBreak = true;
                                                break;
                                            }
                                        }
                                    }
                                    if (shouldBreak) {
                                        break;
                                    }
                                }
                            }
                            if (!shouldBreak) {
                                addedElementChecking.add(lastGatewayElement);
                            }
                        } else if (element.getSubType().equals("join")) {
                            addedElementChecking.add(element.getId());
                        }
                        break;
                    case "subProcess", "transaction":
                        jsonArray.put(SubProcess.createSubProcess(element.getId(), element.getName()));
                        createBoundaryEvent(element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
                        break;
                    case "callActivity":
                        jsonArray.put(SubProcess.createCallActivity(element.getId(), element.getName()));
                        createBoundaryEvent(element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
                        break;
                    case "exclusiveGateway":
                        if (element.getSubType().equals("fork")) {
                            JSONObject doWhileJsonObjectexclusive = null;
                            if (doWhileFlag) {
                                doWhileJsonObjectexclusive = DoWhile.createDoWhile(element.getId(), "DoWhile_" + element.getName());
                            }
                            List<BPMNElement> outgoingElements = element.getOutgoingElements();
                            JSONObject switchCaseJsonObject = SwitchCase.createSwitchCase(element.getId(), element.getName());
                            int conditionCounter = 1;
                            for (BPMNElement outgoing : outgoingElements) {
                                if (!element.isGatewayDefaultFlag()) {
                                    if (outgoing.getCondition() == null || outgoing.getCondition().isEmpty()) {
                                      //  logger.info(CONDITION_BRANCH_MISSING_EXCLUSIVE + " {}", element.getId());
                                    //    errorMessageArrayCreateJSONData.add(CONDITION_BRANCH_MISSING_EXCLUSIVE + element.getId());
                                        outgoing.setCondition(CONDITION + conditionCounter++);
                                        throw new CommonException(CONDITION_BRANCH_MISSING_EXCLUSIVE + element.getId());
                                    }
                                    GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, doWhileFlag, values, messageFlows, false);
                                    switchCaseJsonObject.getJSONObject(DECISION_CASES).put(outgoing.getCondition(), gatewaysDTO.getJsonArray());
                                    errorMessageArrayCreateJSONData.addAll(gatewaysDTO.getErrorCases());
                                } else {
                                    if (outgoing.getCondition() != null) {
                                        GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, doWhileFlag, values, messageFlows, false);
                                        switchCaseJsonObject.getJSONObject(DECISION_CASES).put(outgoing.getCondition(), gatewaysDTO.getJsonArray());
                                        errorMessageArrayCreateJSONData.addAll(gatewaysDTO.getErrorCases());
                                    } else {
                                        GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, doWhileFlag, values, messageFlows, false);
                                        JSONArray defaultJsonArray = new JSONArray(gatewaysDTO.getJsonArray());
                                        switchCaseJsonObject.getJSONArray("defaultCase").putAll(defaultJsonArray);
                                        errorMessageArrayCreateJSONData.addAll(gatewaysDTO.getErrorCases());
                                    }
                                }

                            }
                            if (doWhileJsonObjectexclusive != null) {
                                doWhileJsonObjectexclusive.put("loopOver", new JSONArray().put(switchCaseJsonObject));
                                String taskReferenceName = lastTaskRefName(jsonArray);
                                JSONObject variables = new JSONObject();
                                variables.put(CONDITION, "${" + taskReferenceName + ".output}");
                                JSONObject setVariableTaskExclusiveGateway = ServiceTask.createSetVariableTask("Set_Variables_" + element.getName(), variables);
                                switchCaseJsonObject.getJSONObject(INPUT_PARAMETERS).put("switchCaseValue", "${workflow.variables.condition}");
                                jsonArray.put(setVariableTaskExclusiveGateway);
                                jsonArray.put(doWhileJsonObjectexclusive);
                            } else {
                                jsonArray.put(switchCaseJsonObject);
                            }
                            List<BPMNElement> bpmnElements = values.get(element.getId());
                            int singleJoin = 0;
                            final String joinGatewayId = lastGatewayElement;
                            for (Map.Entry<String, List<BPMNElement>> keys : values.entrySet()) {
                                if (keys.getValue().stream().map(BPMNElement::getId).anyMatch(x -> x.equals(joinGatewayId))) {
                                    singleJoin++;
                                }
                            }
                            if (singleJoin > 1) {
                                values.remove(element.getId());
                                for (BPMNElement bpmnElement : bpmnElements) {
                                    if ((bpmnElement.getId().equals(lastGatewayElement))) {
                                        List<BPMNElement> nextElements = bpmnElement.getOutgoingElements();
                                        for (BPMNElement bpmnElement1 : nextElements) {
                                            if (bpmnElements.stream().map(BPMNElement::getId).noneMatch(x -> x.equals(bpmnElement1.getId()))) {
                                                addedElementChecking.remove(lastGatewayElement);
                                                shouldBreak = true;
                                                break;
                                            }
                                        }
                                    }
                                    if (shouldBreak) {
                                        break;
                                    }
                                }
                            }
                            if (!shouldBreak) {
                                addedElementChecking.add(lastGatewayElement);
                            }
                        } else if (element.getSubType().equals("join")) {
                            addedElementChecking.add(element.getId());
                        }
                        break;

                    case "serviceTask":
                        if (!containsElementReference(jsonArray, element.getId())) {
                            if (!element.getVariables().isEmpty()) {
                                JSONObject variablesJson = new JSONObject(element.getVariables());
                                jsonArray.put(ServiceTask.createSetVariableTask(element.getId(), variablesJson));
                            } else if (!element.getHttpTasks().isEmpty()) {
                                jsonArray.put(Task.createHttpTask(element.getId(), element.getName(), element.getHttpTasks().get("url"), element.getHttpTasks().get("method")));
                            } else {
                                jsonArray.put(Task.createTask(element.getId(), element.getName()));
                            }
                        }
                        createBoundaryEvent(element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
                        break;
                    case "userTask", "manualTask":
                        HumanTaskHandler userTaskHandler = new HumanTaskHandler();
                        Map<String, Object> taskDetails1 = new HashMap<>();
                        taskDetails1.put("TaskName", element.getName());
                        if (!containsElementReference(jsonArray, element.getId())) {
                            JSONObject userTask = userTaskHandler.createTask(element.getId(), taskDetails1);
                            jsonArray.put(userTask);
                        }
                        createBoundaryEvent(element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
                        break;

                    case "boundaryEvent":
                        if (element.getSubType().equals("cancelEventDefinition")) {
                            JSONObject switchCaseJsonObject = SwitchCase.createSwitchCase(element.getId(), element.getName());
                            for (BPMNElement outgoing : element.getOutgoingElements()) {
                                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, doWhileFlag, values, messageFlows, false);
                                switchCaseJsonObject.getJSONObject(DECISION_CASES).put("failed", gatewaysDTO.getJsonArray());
                                errorMessageArrayCreateJSONData.addAll(gatewaysDTO.getErrorCases());
                            }
                            jsonArray.put(switchCaseJsonObject);
                        } else if (element.getSubType().equals("timerEventDefinition")) {
                            if (element.isInterruptingFlag()) {
                                //interrupting
                                String taskName = getNameByTaskReferenceName(jsonArray, element.getCondition() + "_ref");
                                JSONObject tasDefinition = createTasDefinition(taskName, element.getScript());
                                String outputFilePath = "TaskDefinition.json";
                                collectTaskIds(element, removeId);

                                try {
                                    Path file1 = folderPath.resolve(outputFilePath);
                                    Files.write(file1, tasDefinition.toString(2).getBytes());
                                } catch (Exception e) {
                                    logger.error("Exception occurred in creating Taskdefinition.json");
                                }
                            }
                        }
                        break;
                    case "sendTask":
                        jsonArray.put(Task.createHttpTask(element.getId(), element.getName(), element.getHttpTasks().get("url"), element.getHttpTasks().get("method")));
                        createBoundaryEvent(element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
                        break;
                    case "receiveTask":
                        jsonArray.put(Task.createWaitTask(element.getId(), element.getName()));
                        createBoundaryEvent(element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
                        break;
                    case "intermediateCatchEvent":
                        jsonArray.put(IntermediateCatchEvent.getIntermediateCatchEvent(element, addedElementChecking, timeZone, messageFlows));
                        break;
                    case "intermediateThrowEvent":
                        JSONObject intermediateThrowEventJson = IntermediateThrowEvent.getIntermediateThrowEvent(element);
                        if (!intermediateThrowEventJson.isEmpty()) {
                            jsonArray.put(intermediateThrowEventJson);
                        }
                        break;
                    case "endEvent":
                        switch (element.getSubType()) {
                            case "error":
                                jsonArray.put(EndEvent.createErrorEndEvent(element.getId(), element.getName()));
                                break;
                            case "message":
                                jsonArray.put(EndEvent.createMessageEndEvent(element.getId(), element.getName()));
                                break;
                            case "escalation":
                                jsonArray.put(EndEvent.createEscalationEndEvent(element.getId(), element.getName()));
                                break;
                            case "signal":
                                jsonArray.put(EndEvent.createSignalEndEvent(element.getId(), element.getName(), element.getEventName()));
                                jsonArray.put(EndEvent.waitForSignalMessageToTrigger(element.getId(), element.getName(), element.getEventName()));
                                break;
                            case "terminate":
                                jsonArray.put(EndEvent.createTerminateEndEvent(element.getId(), element.getName()));
                                break;
                            case "cancel":
                                jsonArray.put(EndEvent.createCancelEndEvent(element.getId(), element.getName()));
                                break;

                            case "script":
                                jsonArray.put(EndEvent.createInlineEndEvent(element.getId(), element.getName()));
                                break;
                            case "none":
                                jsonArray.put(EndEvent.createDefaultEndEvent(element.getId(), element.getName()));
                                break;
                        }
                        break;
                    case "eventBasedGateway":
                        if (element.getSubType().equals("fork")) {
                            JSONObject doWhileJsonObjectexclusive = null;
                            if (doWhileFlag) {
                                doWhileJsonObjectexclusive = DoWhile.createDoWhile(element.getId(), "DoWhile_" + element.getName());
                            }
                            List<BPMNElement> outgoingElements = element.getOutgoingElements();
                            String inputValue = "${wait_" + element.getId() + "_ref.input.eventType}";
                            JSONObject switchCaseJsonObject = SwitchCase.createEventBaseGatewaySwitchCase(element.getId(), element.getName(), inputValue);
                            JSONObject waitTaskJson = Task.createWaitTaskWithInputParameter(element.getId());
                            JSONObject eventTaskJson = EmptyEventTask.createEmptyEventTask(element.getId());
                            for (BPMNElement outgoing : outgoingElements) {
                                if (outgoing.getSubType() == null || outgoing.getSubType().isEmpty()) {
                                    logger.info(UNSUPPORTED_TASK_TO_GATEWAY, element.getId());
                                    throw new UnsupportedEventBasedTaskException((UNSUPPORTED_TASK_TO_GATEWAY + element.getId()));
                                }
                                GatewaysDTO gatewaysDTO = SubProcessService.countTasksInPath(outgoing, addedElementChecking, folderPath, doWhileFlag, values, messageFlows, false);
                                switchCaseJsonObject.getJSONObject(DECISION_CASES).put(outgoing.getSubType() + "_" + outgoing.getName(), gatewaysDTO.getJsonArray());
                                errorMessageArrayCreateJSONData.addAll(gatewaysDTO.getErrorCases());
                            }
                            if (doWhileJsonObjectexclusive != null) {
                                doWhileJsonObjectexclusive.put("loopOver", new JSONArray().put(switchCaseJsonObject));
                                String taskReferenceName = lastTaskRefName(jsonArray);
                                JSONObject variables = new JSONObject();
                                variables.put(CONDITION, "${" + taskReferenceName + ".output}");
                                JSONObject setVariableTaskExclusiveGateway = ServiceTask.createSetVariableTask("Set_Variables_" + element.getName(), variables);
                                switchCaseJsonObject.getJSONObject(INPUT_PARAMETERS).put("switchCaseValue", "${workflow.variables.condition}");
                                jsonArray.put(setVariableTaskExclusiveGateway);
                                jsonArray.put(eventTaskJson);
                                jsonArray.put(waitTaskJson);
                                jsonArray.put(doWhileJsonObjectexclusive);
                            } else {
                                jsonArray.put(eventTaskJson);
                                jsonArray.put(waitTaskJson);
                                jsonArray.put(switchCaseJsonObject);
                            }
                            List<BPMNElement> bpmnElements = values.get(element.getId());
                            int singleJoin = 0;
                            final String joinGatewayId = lastGatewayElement;
                            for (Map.Entry<String, List<BPMNElement>> keys : values.entrySet()) {
                                if (keys.getValue().stream().map(BPMNElement::getId).anyMatch(x -> x.equals(joinGatewayId))) {
                                    singleJoin++;
                                }
                            }
                            if (singleJoin > 1) {
                                values.remove(element.getId());
                                for (BPMNElement bpmnElement : bpmnElements) {
                                    if ((bpmnElement.getId().equals(lastGatewayElement))) {
                                        List<BPMNElement> nextElements = bpmnElement.getOutgoingElements();
                                        for (BPMNElement bpmnElement1 : nextElements) {
                                            if (bpmnElements.stream().map(BPMNElement::getId).noneMatch(x -> x.equals(bpmnElement1.getId()))) {
                                                addedElementChecking.remove(lastGatewayElement);
                                                shouldBreak = true;
                                                break;
                                            }
                                        }
                                    }
                                    if (shouldBreak) {
                                        break;
                                    }
                                }
                            }
                            if (!shouldBreak) {
                                addedElementChecking.add(lastGatewayElement);
                            }
                        } else if (element.getSubType().equals("join")) {
                            addedElementChecking.add(element.getId());
                        }
                        break;
                    default:
                        break;
                }
            }
            l++;
        }
        if (!removeId.isEmpty()) {
            createJSONElement.setJsonArray(filterTasksById(jsonArray, removeId));
            return createJSONElement;
        }
        createJSONElement.setErrorFromCreateJSONElements(errorMessageArrayCreateJSONData);
        createJSONElement.setJsonArray(jsonArray);
        return createJSONElement;
    }

    public static String lastTaskRefName(JSONArray jsonArray) {
        String taskReferenceName = null;
        if (jsonArray.length() > 0) {
            // Get the last JSONObject in the array
            JSONObject lastObject = jsonArray.getJSONObject(jsonArray.length() - 1);

            // Retrieve the taskReferenceName
            taskReferenceName = lastObject.getString("taskReferenceName");
        }
        return taskReferenceName;
    }


    public void processServiceTask(Map<String, BPMNElement> elementTaskMaps, Element element, String tagName) {
        Map<String, String> variables = new HashMap<>();
        int incoming = InclusiveGateway.countIncomingGateway(element);
        // Check and process camunda:expression
        if (!element.getAttribute("camunda:expression").isEmpty()) {
            String expression = element.getAttribute("camunda:expression");
            if (expression.contains("execution.setVariable")) {
                // Extract key-value pairs from the expression
                Pattern pattern = Pattern.compile("setVariable\\(('([^']+)'|([^,]+)),\\s*('([^']+)'|([^,\\)]+))\\)");
                Matcher matcher = pattern.matcher(expression);

                while (matcher.find()) { // If a match is found, add the variable directly
                    String key = matcher.group(2) != null ? matcher.group(2) : matcher.group(3);
                    String value = matcher.group(5) != null ? matcher.group(5) : matcher.group(6);
                    variables.put(key, value);
                }
            }
        }

        // Add the BPMNElement with or without variables to the map
        if (variables.isEmpty()) {
            NodeList sendTaskChildNodes = element.getChildNodes();
            Map<String, String> inputParameters = new HashMap<>();

            for (int j = 0; j < sendTaskChildNodes.getLength(); j++) {
                Node childNode = sendTaskChildNodes.item(j);
                if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                    Element childElement = (Element) childNode;
                    String ch = ProcessingChildXML.xmlSplitByColon(childElement.getTagName());

                    if (ch != null && ch.equals("extensionElements")) {
                        NodeList extensionElementsChildNodes = childNode.getChildNodes();
                        inputParameters = ProcessingChildXML.getUrlAndMethodFromServiceTask(extensionElementsChildNodes);
                    }
                }
            }
            if (!inputParameters.isEmpty()) {
                BPMNElement element1 = new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name"), tagName).build();
                element1.setHttpTasks(inputParameters);
                element1.setIncoming(incoming);
                elementTaskMaps.put(element.getAttribute("id"), element1);
            } else {
                // No variables found, use the constructor without variables
                elementTaskMaps.put(element.getAttribute("id"), new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name"), tagName).incoming(incoming).build());
            }
        } else {
            // Variables found, use the constructor with variables
            elementTaskMaps.put(element.getAttribute("id"), new BPMNElement.Builder(element.getAttribute("id"), element.getAttribute("name"), tagName).variables(variables).incoming(incoming).build());
        }

    }

    public static void traverse(BPMNElement element, Set<String> visited, List<BPMNElement> sortedElements) {
        // Check if the element has already been visited
        if (!visited.contains(element.getId())) {
            // Mark the current element as visited
            visited.add(element.getId());
            sortedElements.add(element);

            // Iterate through the outgoing elements
            for (BPMNElement next : element.getOutgoingElements()) {
                // Recursively traverse each outgoing element
                traverse(next, visited, sortedElements);
            }
        }
    }


    public static void setOutgoingElement(Map<String, String[]> flows, Map<String, BPMNElement> elementTaskMaps, List<String> duplicateList) {
        List<String> gateways = Arrays.asList("complexGateway", "exclusiveGateway", "inclusiveGateway", "parallelGateway");
        for (String[] flow : flows.values()) {
            if (duplicateList.contains(flow[0]) || duplicateList.contains(flow[1])) {
                continue;
            }
            BPMNElement source = elementTaskMaps.get(flow[0]);
            BPMNElement target = elementTaskMaps.get(flow[1]);

            if (!CircularReferenceFinding.hasCircularReference(source, target)) {
                if (source.getType() != null && source.getType().equals("complexGateway")) {
                    target.setWhileLoopEnd(true);
                }
                if (source.getIncoming() > 1 && !gateways.contains(source.getType())) {
                    source.setWhileLoopStart(true);
                }
                source.addOutgoingElement(target);
            } else {
                if (source.getType() != null && gateways.contains(source.getType())) {
                    BPMNElement bp = target.getOutgoingElements().getFirst();
                    target.setTargetElementDoWhile(new WeakReference<>(bp));
                    target.setOutgoingElements(new ArrayList<>());
                    source.addOutgoingElement(target);
                } else {
                    target.setWhileLoopStart(true);
                    source.setTargetElementDoWhile(new WeakReference<>(target));
                }

            }
        }
    }

    public static JSONArray filterTasksById(JSONArray jsonArray, Set<String> idsToRemove) {
        // Iterate the array in reverse to avoid index issues when removing items
        for (int i = jsonArray.length() - 1; i >= 0; i--) {
            JSONObject task = jsonArray.getJSONObject(i);
            String taskReferenceName = task.optString("taskReferenceName", "");

            // Remove '_ref' suffix and check if it matches any ID in the set
            String cleanTaskReference = taskReferenceName.replace("_ref", "");
            if (idsToRemove.contains(cleanTaskReference)) {
                jsonArray.remove(i); // Remove the task from the array
            }
        }
        return jsonArray;
    }

}

