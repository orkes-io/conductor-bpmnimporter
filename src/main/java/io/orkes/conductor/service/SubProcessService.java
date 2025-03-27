package io.orkes.conductor.service;

import static io.orkes.conductor.common.HelperUtil.containsElementReference;
import static io.orkes.conductor.common.HelperUtil.getScriptFromScriptTask;
import static io.orkes.conductor.common.IntermediateEventUtil.getConditionFromIntermediateCatchEvent;
import static io.orkes.conductor.common.MultiInstanceUtil.createDynamicTasksJson;
import static io.orkes.conductor.common.MultiInstanceUtil.getInputCollection;
import static io.orkes.conductor.service.BPMNFileProcessing.lastTaskRefName;
import static io.orkes.conductor.task.EmptyEventTask.createEmptyEventTask;
import static io.orkes.conductor.task.Task.createWaitTaskWithInputParameter;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.json.JSONArray;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import io.orkes.conductor.common.*;
import io.orkes.conductor.enumerator.CamundaKeys;
import io.orkes.conductor.exceptionhandle.exception.*;
import io.orkes.conductor.handler.tasks.BusinessTaskHandler;
import io.orkes.conductor.handler.tasks.HumanTaskHandler;
import io.orkes.conductor.handler.tasks.InlineTaskHandler;
import io.orkes.conductor.model.BPMNElement;
import io.orkes.conductor.model.BPMNError;
import io.orkes.conductor.model.GatewaysDTO;
import io.orkes.conductor.task.*;

@Service
public class SubProcessService {

  static Logger logger = LoggerFactory.getLogger(SubProcessService.class);
  static String EXCEPTION_MESSAGE = "Exception in file processing";
  public static final String UNLINKED_TASK_FOUND = "Unlinked task  found";
  public static final String NAME_REQUIRED_FOR = "Name required for :";
  public static final String UNLINKED_GATEWAY_FOUND = "Unlinked gateway  found";
  public static final String CONDITION_BRANCH_ERROR =
      "Condition branch name is required for gateways";
  public static final String MULTIPLE_JOIN_ERROR = "Multiple joining to task  found";
  public static final String EVENT_DEFINITION = "EventDefinition";
  public static final String SUBPROCESS = "subProcess";
  public static final String UNSUPPORTED_TASK_TO_GATEWAY =
      "UnSupported Task attached to an event based gateway";

  public static Set<String> processingSubProcess(
      Set<String> unsupportedTasks,
      NodeList subProcessChildNodes,
      String id,
      Path folderPath,
      Document doc,
      String timezone,
      Set<String> messageFlows)
      throws IOException {

    JSONObject jsonData = Common.createIntialCode("subFlow_" + id + ".");
    Map<String, BPMNElement> elementTaskMaps = new HashMap<>();
    Map<String, String[]> flows = new LinkedHashMap<>();
    String startEventId = null;
    Set<String> strings = new HashSet<>();
    List<Element> sequenceElements = new ArrayList<>();
    String event = "definitions";
    Map<String, List<String>> joinsToForks = new HashMap<>();
    Set<String> openGateways = new HashSet<>();
    Set<String> closeGateways = new HashSet<>();
    for (int m = 0; m < subProcessChildNodes.getLength(); m++) {
      Node childNodes = subProcessChildNodes.item(m);
      if (childNodes.getNodeType() == Node.ELEMENT_NODE) {
        Element element = (Element) childNodes;
        strings.add(element.getAttribute("id"));
        String tagName = ProcessingChildXML.xmlSplitByColon(element.getTagName());
        if (element.getTagName().startsWith("bpmn") || element.getTagName().startsWith("bpmn2")) {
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
          if (event.endsWith(EVENT_DEFINITION) && element.getTagName().endsWith(EVENT_DEFINITION)) {
            continue;
          } else if (event.equals(SUBPROCESS) && element.getTagName().endsWith(EVENT_DEFINITION)) {
            continue;
          } else if (event.equals("transaction")
              && element.getTagName().endsWith(EVENT_DEFINITION)) {
            continue;
          }
        }
        switch (tagName) {
          case "startEvent":
            if (ErrorChecking.unlinkedStart(element)) {
              logger.error("Exception :- Unlinked start event found");
              throw new UnlinkedStartEventException("Unlinked start event found");
            }
            event = tagName;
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
              bpStart.setCondition(SubTypeSelection.timerEventProcessing(element));
            }
            if ("signal".equals(subType1)) {
              String refName = SubTypeSelection.signalEventTypeProcessing(element);
              if (refName == null) {
                throw new RefNameRequiredException("Ref Name required for signal start event");
              }
              bpStart.setEventName(refName);
            }
            if (startEventId != null) {
              logger.error("Exception :- Multiple start event is not supported");
              throw new MultipleStartEventException("Multiple start event is not supported");
            }
            startEventId = element.getAttribute("id");
            bpStart.setIncoming(InclusiveGateway.countIncomingGateway(element));
            elementTaskMaps.put(element.getAttribute("id"), bpStart);

            break;
          case "userTask", "receiveTask", "businessRuleTask", "task", "manualTask":
            if (element.getAttribute("isForCompensation").isEmpty()) {
              if (!element.getTagName().split(":")[0].equals("zeebe")) {
                if (ErrorChecking.unlinkedTasks(element)) {
                  logger.error("Exception :- Unlinked task event found");
                  throw new UnlinkedTasksException(UNLINKED_TASK_FOUND);
                }
                if (ErrorChecking.multipleJoiningTasks(element)) {
                  logger.error("Exception :- Multiple joining to task  found");
                  throw new MultipleJoiningTaskException(MULTIPLE_JOIN_ERROR);
                }
              }
            }
            if (element.getAttribute("name").isEmpty()) {
              if (!element.getTagName().split(":")[0].equals("zeebe")) {
                throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
              }
            }
            event = tagName;
            if (!element.getAttribute("id").isEmpty()) {
              elementTaskMaps.put(
                  element.getAttribute("id"),
                  new BPMNElement.Builder(
                          element.getAttribute("id"), element.getAttribute("name"), tagName)
                      .incoming(InclusiveGateway.countIncomingGateway(element))
                      .build());
            }
            Element multiElement = SubTypeSelection.multiInstanceProcessing(element);
            if (multiElement != null) {
              List<Map<String, Object>> inputCollection = getInputCollection(multiElement);
              if (!inputCollection.isEmpty()) {
                elementTaskMaps.put(
                    element.getAttribute("id"),
                    new BPMNElement.Builder(
                            element.getAttribute("id"),
                            element.getAttribute("name"),
                            "multiInstanceLoopCharacteristics")
                        .inputCollection(inputCollection)
                        .subType(tagName)
                        .incoming(InclusiveGateway.countIncomingGateway(element))
                        .build());
              }
            }
            break;
          case "inclusiveGateway", "complexGateway":
            if (ErrorChecking.unlinkedTasks(element)) {
              throw new UnlinkedTasksException(UNLINKED_GATEWAY_FOUND);
            }
            event = tagName;
            BPMNElement inclusiveGatewayBpmnElement =
                new BPMNElement.Builder(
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
            elementTaskMaps.put(element.getAttribute("id"), inclusiveGatewayBpmnElement);

            break;
          case "serviceTask":
            if (element.getAttribute("isForCompensation").isEmpty()) {
              if (ErrorChecking.unlinkedTasks(element)) {
                throw new UnlinkedTasksException(UNLINKED_TASK_FOUND);
              }
            }
            if (ErrorChecking.multipleJoiningTasks(element)) {
              throw new MultipleJoiningTaskException(MULTIPLE_JOIN_ERROR);
            }
            if (element.getAttribute("name").isEmpty()) {
              throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
            }
            event = tagName;
            BPMNFileProcessing bpmnFileProcessing = new BPMNFileProcessing();
            bpmnFileProcessing.processServiceTask(elementTaskMaps, element, tagName);
            Element multiElement1 = SubTypeSelection.multiInstanceProcessing(element);
            if (multiElement1 != null) {
              List<Map<String, Object>> inputCollection = getInputCollection(multiElement1);
              if (!inputCollection.isEmpty()) {
                elementTaskMaps.put(
                    element.getAttribute("id"),
                    new BPMNElement.Builder(
                            element.getAttribute("id"),
                            element.getAttribute("name"),
                            "multiInstanceLoopCharacteristics")
                        .inputCollection(inputCollection)
                        .subType(tagName)
                        .incoming(InclusiveGateway.countIncomingGateway(element))
                        .build());
              }
            }
            break;
          case "exclusiveGateway":
            if (ErrorChecking.unlinkedTasks(element)) {
              throw new UnlinkedTasksException(UNLINKED_GATEWAY_FOUND);
            }
            event = tagName;
            BPMNElement exclusiveGatewayBpmnElement =
                new BPMNElement.Builder(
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
            if (element.getAttribute("isForCompensation").isEmpty()) {
              if (ErrorChecking.unlinkedTasks(element)) {
                throw new UnlinkedTasksException(UNLINKED_TASK_FOUND);
              }
            }
            if (ErrorChecking.multipleJoiningTasks(element)) {
              throw new MultipleJoiningTaskException(MULTIPLE_JOIN_ERROR);
            }
            if (element.getAttribute("name").isEmpty()) {
              throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
            }
            event = tagName;
            String script = getScriptFromScriptTask(element);
            elementTaskMaps.put(
                element.getAttribute("id"),
                new BPMNElement.Builder(
                        element.getAttribute("id"), element.getAttribute("name"), tagName)
                    .script(script)
                    .incoming(InclusiveGateway.countIncomingGateway(element))
                    .build());
            Element multiElement2 = SubTypeSelection.multiInstanceProcessing(element);
            if (multiElement2 != null) {
              List<Map<String, Object>> inputCollection = getInputCollection(multiElement2);
              if (!inputCollection.isEmpty()) {
                elementTaskMaps.put(
                    element.getAttribute("id"),
                    new BPMNElement.Builder(
                            element.getAttribute("id"),
                            element.getAttribute("name"),
                            "multiInstanceLoopCharacteristics")
                        .inputCollection(inputCollection)
                        .subType(tagName)
                        .incoming(InclusiveGateway.countIncomingGateway(element))
                        .build());
              }
            }
            break;
          case "subProcess":
            if (ErrorChecking.unlinkedTasks(element)) {
              throw new UnlinkedTasksException("Unlinked subprocess event found");
            }
            if (ErrorChecking.multipleJoiningTasks(element)) {
              throw new MultipleJoiningTaskException("Multiple joining to sub process found");
            }
            if (element.getAttribute("name").isEmpty()) {
              throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
            }
            event = tagName;
            elementTaskMaps.put(
                element.getAttribute("id"),
                new BPMNElement.Builder(
                        element.getAttribute("id"),
                        "subProcess_" + element.getAttribute("id"),
                        tagName)
                    .build());
            NodeList subProcessChildNodes2 = element.getChildNodes();
            Set<String> dupli1 =
                SubProcessService.processingSubProcess(
                    unsupportedTasks,
                    subProcessChildNodes2,
                    element.getAttribute("id"),
                    folderPath,
                    doc,
                    timezone,
                    messageFlows);
            strings.addAll(dupli1);
            break;
          case "callActivity":
            if (ErrorChecking.unlinkedTasks(element)) {
              throw new UnlinkedTasksException("Unlinked call activity event found");
            }
            if (ErrorChecking.multipleJoiningTasks(element)) {
              throw new MultipleJoiningTaskException("Multiple joining to call activity found");
            }
            if (element.getAttribute("name").isEmpty()) {

              throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
            }
            event = tagName;
            strings.add(element.getAttribute("id"));
            elementTaskMaps.put(
                element.getAttribute("id"),
                new BPMNElement.Builder(
                        element.getAttribute("id"),
                        "callActivity_" + element.getAttribute("id"),
                        tagName)
                    .incoming(InclusiveGateway.countIncomingGateway(element))
                    .build());

            break;
          case "transaction":
            if (ErrorChecking.unlinkedTasks(element)) {
              throw new UnlinkedTasksException("Unlinked transaction event found");
            }
            if (ErrorChecking.multipleJoiningTasks(element)) {
              throw new MultipleJoiningTaskException("Multiple joining to transaction found");
            }
            if (element.getAttribute("name").isEmpty()) {

              throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
            }
            event = tagName;
            elementTaskMaps.put(
                element.getAttribute("id"),
                new BPMNElement.Builder(
                        element.getAttribute("id"),
                        "transaction_" + element.getAttribute("id"),
                        tagName)
                    .incoming(InclusiveGateway.countIncomingGateway(element))
                    .build());
            NodeList subProcessChildNodes1 = element.getChildNodes();
            Set<String> dupli2 =
                SubProcessService.processingSubProcess(
                    unsupportedTasks,
                    subProcessChildNodes1,
                    element.getAttribute("id"),
                    folderPath,
                    doc,
                    timezone,
                    messageFlows);
            strings.addAll(dupli2);
            break;
          case "sendTask":
            if (element.getAttribute("isForCompensation").isEmpty()) {
              if (ErrorChecking.unlinkedTasks(element)) {
                throw new UnlinkedTasksException(UNLINKED_TASK_FOUND);
              }
            }
            if (ErrorChecking.multipleJoiningTasks(element)) {
              throw new MultipleJoiningTaskException(MULTIPLE_JOIN_ERROR);
            }
            if (element.getAttribute("name").isEmpty()) {

              throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
            }
            event = tagName;
            NodeList sendTaskChildNodes = element.getChildNodes();
            Map<String, String> inputParameters = new HashMap<>();

            for (int j = 0; j < sendTaskChildNodes.getLength(); j++) {
              Node childNode = sendTaskChildNodes.item(j);
              if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                Element childElement = (Element) childNode;
                String ch = ProcessingChildXML.xmlSplitByColon(childElement.getTagName());

                if (ch != null && ch.equals("extensionElements")) {
                  NodeList extensionElementsChildNodes = childNode.getChildNodes();
                  inputParameters =
                      ProcessingChildXML.getHttpParameterValues(extensionElementsChildNodes);
                }
              }
            }
            BPMNElement element1 =
                new BPMNElement.Builder(
                        element.getAttribute("id"), element.getAttribute("name"), tagName)
                    .incoming(InclusiveGateway.countIncomingGateway(element))
                    .build();
            element1.setHttpTasks(inputParameters);

            elementTaskMaps.put(element.getAttribute("id"), element1);
            Element multiElement3 = SubTypeSelection.multiInstanceProcessing(element);
            if (multiElement3 != null) {
              List<Map<String, Object>> inputCollection = getInputCollection(multiElement3);
              if (!inputCollection.isEmpty()) {
                elementTaskMaps.put(
                    element.getAttribute("id"),
                    new BPMNElement.Builder(
                            element.getAttribute("id"),
                            element.getAttribute("name"),
                            "multiInstanceLoopCharacteristics")
                        .inputCollection(inputCollection)
                        .subType(tagName)
                        .incoming(InclusiveGateway.countIncomingGateway(element))
                        .build());
              }
            }
            break;
          case "endEvent":
            if (ErrorChecking.multipleJoiningTasks(element)) {
              throw new MultipleJoiningTaskException("Multiple joining to end task found");
            }
            event = tagName;
            String subType = SubTypeSelection.processingSubType(element);
            String refName = null;
            if ("signal".equals(subType)) {
              refName = SubTypeSelection.signalEventTypeProcessing(element);
              if (refName == null) {
                throw new RefNameRequiredException("Ref Name required for signal end event");
              }
            }
            elementTaskMaps.put(
                element.getAttribute("id"),
                new BPMNElement.Builder(
                        element.getAttribute("id"),
                        element.getAttribute("name").isEmpty()
                            ? subType + "End"
                            : element.getAttribute("name"),
                        tagName)
                    .subType(subType)
                    .incoming(InclusiveGateway.countIncomingGateway(element))
                    .eventName(refName)
                    .build());
            break;

          case "intermediateCatchEvent":
            if (ErrorChecking.unlinkedTasks(element)) {
              throw new UnlinkedTasksException("Unlinked intermediate event found");
            }
            if (ErrorChecking.multipleJoiningTasks(element)) {
              throw new MultipleJoiningTaskException(
                  "Multiple joining to intermediate event found");
            }
            if (element.getAttribute("name").isEmpty()) {

              throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
            }

            event = tagName;
            String subTypeIntermediateCatch = SubTypeSelection.processingSubType(element);

            String intermediateCondition = getConditionFromIntermediateCatchEvent(element);
            BPMNElement bpInter =
                new BPMNElement.Builder(
                        element.getAttribute("id"),
                        element.getAttribute("name").isEmpty()
                            ? subTypeIntermediateCatch + "IntermediateCatch"
                            : element.getAttribute("name"),
                        tagName)
                    .subType(subTypeIntermediateCatch)
                    .condition(intermediateCondition)
                    .build();
            if ("timer".equals(subTypeIntermediateCatch)) {
              bpInter.setCondition(SubTypeSelection.timerEventProcessing(element));
              bpInter.setTimeType(SubTypeSelection.timerEventTypeProcessing(element));
            }
            refName = null;
            if ("signal".equals(subTypeIntermediateCatch)) {
              refName = SubTypeSelection.signalEventTypeProcessing(element);
              if (refName == null) {
                throw new RefNameRequiredException(
                    "Ref Name required for signal intermediate event");
              }
              bpInter.setEventName(refName);
            }

            bpInter.setIncoming(InclusiveGateway.countIncomingGateway(element));
            elementTaskMaps.put(element.getAttribute("id"), bpInter);
            break;
          case "intermediateThrowEvent":
            if (ErrorChecking.unlinkedTasks(element)) {
              throw new UnlinkedTasksException("Unlinked intermediate event found");
            }
            if (ErrorChecking.multipleJoiningTasks(element)) {
              throw new MultipleJoiningTaskException(
                  "Multiple joining to intermediate event found");
            }
            if (element.getAttribute("name").isEmpty()) {
              throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
            }
            event = tagName;
            String subTypeIntermediateThrow = SubTypeSelection.processingSubType(element);
            refName = null;
            if ("signal".equals(subTypeIntermediateThrow)) {
              refName = SubTypeSelection.signalEventTypeProcessing(element);
              if (refName == null) {
                throw new RefNameRequiredException(
                    "Ref Name required for signal intermediate event");
              }
            }
            elementTaskMaps.put(
                element.getAttribute("id"),
                new BPMNElement.Builder(
                        element.getAttribute("id"),
                        element.getAttribute("name").isEmpty()
                            ? subTypeIntermediateThrow + "IntermediateThrow"
                            : element.getAttribute("name"),
                        tagName)
                    .subType(subTypeIntermediateThrow)
                    .incoming(InclusiveGateway.countIncomingGateway(element))
                    .eventName(refName)
                    .build());

            break;

          case "sequenceFlow":
            event = tagName;
            sequenceElements.add(element);
            flows.put(
                element.getAttribute("id"),
                new String[] {
                  element.getAttribute("sourceRef"), element.getAttribute("targetRef")
                });

            break;
          case "parallelGateway":
            if (ErrorChecking.unlinkedTasks(element)) {
              throw new UnlinkedTasksException(UNLINKED_GATEWAY_FOUND);
            }
            event = tagName;
            BPMNElement parallelGatewayBpmnElement =
                new BPMNElement.Builder(
                        element.getAttribute("id"), element.getAttribute("name"), tagName)
                    .build();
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

          case "boundaryEvent":
            if (element.getAttribute("name").isEmpty()) {
              {
                throw new NameRequiredException(NAME_REQUIRED_FOR + tagName);
              }
            }
            event = tagName;
            flows.put(
                element.getAttribute("id"),
                new String[] {element.getAttribute("attachedToRef"), element.getAttribute("id")});

            Map<String, String> compensationTaskDetails = new HashMap<>();
            String cancelActivity = element.getAttribute("cancelActivity");
            boolean interruptingFlag = "true".equals(cancelActivity) || cancelActivity.isEmpty();
            NodeList childNodess = element.getChildNodes();
            for (int j = 0; j < childNodess.getLength(); j++) {
              Node childNode = childNodess.item(j);
              if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                Element childElement = (Element) childNode;
                String childTagName =
                    childElement.getTagName().contains(":")
                        ? childElement.getTagName().split(":")[1]
                        : childElement.getTagName();
                String condition =
                    BoundaryEventUtil.processConditionalEventDefinition(childElement);
                String time = null;
                BPMNError errorDetails = new BPMNError();
                refName = null;
                if ("errorEventDefinition".equals(childTagName)) {
                  errorDetails =
                      BoundaryEventUtil.findErrorDetails(
                          doc,
                          childElement.getAttribute("errorRef"),
                          new String[] {"bpmn:error", "bpmn2:error"},
                          "errorCode");
                }
                if ("cancelEventDefinition".equals(childTagName)) {
                  String outgoingFlowId = BoundaryEventUtil.getOutgoingFlowId(element);
                  compensationTaskDetails =
                      BoundaryEventUtil.findTaskByIncomingFlowId(doc, outgoingFlowId);
                }
                if ("compensateEventDefinition".equals(childTagName)) {
                  compensationTaskDetails =
                      BoundaryEventUtil.findCompensationTaskDetails(
                          doc, element.getAttribute("id"));
                }
                if ("timerEventDefinition".equals(childTagName)) {
                  condition = element.getAttribute("attachedToRef");
                  NodeList timerChildNodes = childElement.getChildNodes();
                  time = BoundaryEventUtil.getTimeDuration(timerChildNodes);
                }
                if ("signalEventDefinition".equals(childTagName)) {
                  refName = element.getAttribute("signalRef");
                  if (refName.isEmpty()) {
                    throw new RefNameRequiredException(
                        "Ref Name required for signal boundary event");
                  }
                }
                elementTaskMaps.put(
                    element.getAttribute("id"),
                    new BPMNElement.Builder(
                            element.getAttribute("id"), element.getAttribute("name"), tagName)
                        .condition(condition)
                        .interruptingFlag(interruptingFlag)
                        .subType(childTagName)
                        .error(errorDetails)
                        .variables(compensationTaskDetails)
                        .script(time)
                        .incoming(InclusiveGateway.countIncomingGateway(element))
                        .eventName(refName)
                        .build());
              }
            }
            break;
          case "messageFlow":
            messageFlows.add(
                element.getAttribute("sourceRef") + ":" + element.getAttribute("targetRef"));
            break;

          case "eventBasedGateway":
            if (ErrorChecking.unlinkedTasks(element)) {
              throw new UnlinkedTasksException(UNLINKED_GATEWAY_FOUND);
            }
            event = tagName;
            BPMNElement eventBaseGatewayBpmnElement =
                new BPMNElement.Builder(
                        element.getAttribute("id"),
                        element.getAttribute("name"),
                        "eventBasedGateway")
                    .build();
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
              String parentTagName =
                  parentElement.getTagName().contains(":")
                      ? parentElement.getTagName().split(":")[1]
                      : parentElement.getTagName();
              if (tagName.endsWith("EventDefinition")) {
                event = parentTagName;
              }
            }
            UnSupportedTasks.getUnsupportedTasks(unsupportedTasks, event, tagName);

            break;
        }
      }
    }
    ErrorChecking.unlinkedSequenceFlow(flows, elementTaskMaps);
    if (!unsupportedTasks.isEmpty()) {
      String names = String.join(", ", unsupportedTasks);
      throw new UnsupportedTaskException("1004:" + names + " are not supported task.");
    }
    Map<String, List<BPMNElement>> values = new HashMap<>();
    if (openGateways.size() != closeGateways.size()) {
      values =
          BPMNFileProcessing.setGatewaysElement(
              flows, openGateways, closeGateways, joinsToForks, elementTaskMaps);
    }
    startEventId = setOutgoingElement(startEventId, flows, elementTaskMaps);
    setConditionalElement(sequenceElements, elementTaskMaps);
    Set<String> visited = new HashSet<>();
    List<BPMNElement> sortedElements = new LinkedList<>();
    traverse(elementTaskMaps.get(startEventId), visited, sortedElements);
    jsonData.put(
        "tasks", createJSONData(sortedElements, folderPath, timezone, values, messageFlows));
    Path file1 = folderPath.resolve("subWorkflow_" + id + ".json");
    Files.write(file1, jsonData.toString(2).getBytes());
    return strings;
  }

  public static JSONArray createJSONData(
      List<BPMNElement> sortedElements,
      Path folderPath,
      String timeZone,
      Map<String, List<BPMNElement>> values,
      Set<String> messageFlows)
      throws IOException {
    JSONArray jsonArray = new JSONArray();
    int l = 0;
    Set<String> addedElementChecking = new HashSet<>();
    boolean doWhileFlag = false;
    while (l < sortedElements.size()) {
      BPMNElement element = sortedElements.get(l);
      if (addedElementChecking.add(element.getId())) {
        if (element.isWhileLoopStart()) {
          doWhileFlag = true;
        }
        String lastGatewayElement = null;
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
                jsonArray.put(
                    StartEvent.createTimerStartEvent(
                        element.getId(), element.getName(), element.getCondition(), timeZone));
                break;
              case "message":
                jsonArray.put(
                    StartEvent.createMessageStartEvent(element.getId(), element.getName()));
                break;
              case "conditional":
                jsonArray.put(
                    StartEvent.createConditionalStartEvent(element.getId(), element.getName()));
                break;
              case "signal":
                jsonArray.put(
                    StartEvent.createSignalStartEvent(
                        element.getId(), element.getName(), element.getEventName()));
                break;

              default:
                if (!element.getVariables().isEmpty()) {
                  HumanTaskHandler humanTaskHandler = new HumanTaskHandler();
                  Map<String, Object> mapHumanTask = new HashMap<>();
                  mapHumanTask.put("TaskName", element.getName());
                  jsonArray.put(humanTaskHandler.createTask(element.getId(), mapHumanTask));
                }
                break;
            }
            break;
          case "scriptTask":
            if (!containsElementReference(jsonArray, element.getId())) {
              Map<String, Object> taskDetails = new HashMap<>();
              taskDetails.put("TaskName", element.getName());
              taskDetails.put("value1", "");
              taskDetails.put("value2", "");
              taskDetails.put("expression", element.getScript());
              InlineTaskHandler inlineTaskHandler = new InlineTaskHandler();
              JSONObject inlineTaskJson =
                  inlineTaskHandler.createTask(element.getId(), taskDetails);
              jsonArray.put(inlineTaskJson);
              BoundaryEventUtil.createBoundaryEvent(
                  element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            }
            break;

          case "task":
            if (!containsElementReference(jsonArray, element.getId())) {
              jsonArray.put(Task.createTask(element.getId(), element.getName()));
            }
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "parallelGateway":
            if (element.getSubType().equals("fork")) {
              JSONObject parallelForkObject = Fork.createFork(element.getId(), element.getName());
              JSONArray parallelTasks = new JSONArray();
              List<BPMNElement> parallelOutgoing = element.getOutgoingElements();
              for (BPMNElement outElements : parallelOutgoing) {
                GatewaysDTO gatewaysDTO =
                    SubProcessService.countTasksInPath(
                        outElements,
                        addedElementChecking,
                        folderPath,
                        doWhileFlag,
                        values,
                        messageFlows,
                        true);
                lastGatewayElement = gatewaysDTO.getLastGatewayId();
                parallelTasks.put(gatewaysDTO.getJsonArray());
              }
              parallelForkObject.put("forkTasks", parallelTasks);
              jsonArray.put(parallelForkObject);
              JSONObject joinJsonObject =
                  Join.createJoin(lastGatewayElement, Collections.emptyList());
              jsonArray.put(joinJsonObject);
              addedElementChecking.add(lastGatewayElement);
            } else if (element.getSubType().equals("join")) {
              addedElementChecking.add(lastGatewayElement);
            }
            break;
          case "inclusiveGateway", "complexGateway":
            if (element.getSubType().equals("fork")) {
              JSONObject doWhileJsonObjecteinclusive = null;
              if (doWhileFlag) {
                doWhileJsonObjecteinclusive =
                    DoWhile.createDoWhile(element.getId(), "DoWhile_" + element.getName());
              }
              JSONObject forkJsonObject = Fork.createFork(element.getId(), element.getName());

              JSONArray forkTasksArray = new JSONArray();
              List<BPMNElement> outgoingElements = element.getOutgoingElements();

              List<String> joinRefs = new ArrayList<>();
              for (BPMNElement outgoing : outgoingElements) {
                if (outgoing.getCondition() == null || outgoing.getCondition().isEmpty()) {
                  throw new CommonException("Condition branch name is required for gateways");
                }
                JSONObject switchCaseJsonObject = SwitchCase.createSwitchCase(outgoing.getId(), "");
                GatewaysDTO gatewaysDTO =
                    countTasksInPath(
                        outgoing,
                        addedElementChecking,
                        folderPath,
                        doWhileFlag,
                        values,
                        messageFlows,
                        false);
                if (element.getType().equals("inclusiveGateway")) {
                  switchCaseJsonObject
                      .getJSONObject("decisionCases")
                      .put("switch_case", gatewaysDTO.getJsonArray());
                } else {
                  switchCaseJsonObject
                      .getJSONObject("decisionCases")
                      .put("switch_case", gatewaysDTO.getJsonArray());
                }
                joinRefs.add(gatewaysDTO.getLastRef());

                JSONArray switchTaskArray = new JSONArray();
                switchTaskArray.put(switchCaseJsonObject);
                if (doWhileFlag) {
                  switchCaseJsonObject
                      .getJSONObject("inputParameters")
                      .put("switchCaseValue", "${workflow.variables.condition}");
                }
                forkTasksArray.put(switchTaskArray);
              }

              forkJsonObject.put("forkTasks", forkTasksArray);
              if (doWhileJsonObjecteinclusive != null) {
                doWhileJsonObjecteinclusive.put(
                    "loopOver",
                    new JSONArray()
                        .put(forkJsonObject)
                        .put(jsonArray.put(Join.createJoin(element.getId(), joinRefs))));
                JSONObject variables = new JSONObject();
                String taskReferenceName = lastTaskRefName(jsonArray);
                variables.put("condition", "${" + taskReferenceName + ".output}");
                JSONObject setVariableTaskExclusiveGateway =
                    ServiceTask.createSetVariableTask(
                        "Set_Variables_" + element.getName(), variables);
                jsonArray.put(setVariableTaskExclusiveGateway);
                jsonArray.put(doWhileJsonObjecteinclusive);
              } else {
                jsonArray.put(forkJsonObject);
                jsonArray.put(Join.createJoin(element.getId(), joinRefs));
              }
            } else if (element.getSubType().equals("join")) {
              addedElementChecking.add(element.getId());
            }
            break;
          case "subProcess", "transaction":
            jsonArray.put(SubProcess.createSubProcess(element.getId(), element.getName()));
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "callActivity":
            jsonArray.put(SubProcess.createCallActivity(element.getId(), element.getName()));
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "exclusiveGateway":
            if (element.getSubType().equals("fork")) {
              JSONObject doWhileJsonObjectexclusive = null;
              if (doWhileFlag) {
                doWhileJsonObjectexclusive =
                    DoWhile.createDoWhile(element.getId(), "DoWhile_" + element.getName());
              }
              List<BPMNElement> outgoingElements1 = element.getOutgoingElements();
              JSONObject switchCaseJsonObject =
                  SwitchCase.createSwitchCase(element.getId(), element.getName());
              for (BPMNElement outgoing : outgoingElements1) {
                if (!element.isGatewayDefaultFlag()) {
                  if (outgoing.getCondition() == null || outgoing.getCondition().isEmpty()) {
                    throw new CommonException(CONDITION_BRANCH_ERROR);
                  }
                  GatewaysDTO gatewaysDTO =
                      SubProcessService.countTasksInPath(
                          outgoing,
                          addedElementChecking,
                          folderPath,
                          doWhileFlag,
                          values,
                          messageFlows,
                          false);
                  switchCaseJsonObject
                      .getJSONObject("decisionCases")
                      .put(outgoing.getCondition(), gatewaysDTO.getJsonArray());
                  lastGatewayElement = gatewaysDTO.getLastGatewayId();
                } else {
                  if (outgoing.getCondition() != null) {
                    GatewaysDTO gatewaysDTO =
                        SubProcessService.countTasksInPath(
                            outgoing,
                            addedElementChecking,
                            folderPath,
                            doWhileFlag,
                            values,
                            messageFlows,
                            false);
                    switchCaseJsonObject
                        .getJSONObject("decisionCases")
                        .put(outgoing.getCondition(), gatewaysDTO.getJsonArray());
                    lastGatewayElement = gatewaysDTO.getLastGatewayId();
                  } else {
                    GatewaysDTO gatewaysDTO =
                        SubProcessService.countTasksInPath(
                            outgoing,
                            addedElementChecking,
                            folderPath,
                            doWhileFlag,
                            values,
                            messageFlows,
                            false);
                    JSONArray defaultJsonArray = new JSONArray(gatewaysDTO.getJsonArray());
                    switchCaseJsonObject.getJSONArray("defaultCase").putAll(defaultJsonArray);
                    lastGatewayElement = gatewaysDTO.getLastGatewayId();
                  }
                }
              }
              if (doWhileJsonObjectexclusive != null) {
                doWhileJsonObjectexclusive.put(
                    "loopOver", new JSONArray().put(switchCaseJsonObject));
                JSONObject variables = new JSONObject();
                String taskReferenceName = lastTaskRefName(jsonArray);
                variables.put("condition", "${" + taskReferenceName + ".output}");
                JSONObject setVariableTaskExclusiveGateway =
                    ServiceTask.createSetVariableTask(
                        "Set_Variables_" + element.getName(), variables);
                switchCaseJsonObject
                    .getJSONObject("inputParameters")
                    .put("switchCaseValue", "${workflow.variables.condition}");
                jsonArray.put(setVariableTaskExclusiveGateway);
                jsonArray.put(doWhileJsonObjectexclusive);
              } else {
                jsonArray.put(switchCaseJsonObject);
              }
              addedElementChecking.add(lastGatewayElement);
            } else if (element.getSubType().equals("join")) {
              addedElementChecking.add(element.getId());
            }
            break;
          case "serviceTask":
            if (!containsElementReference(jsonArray, element.getId())) {
              if (!element.getVariables().isEmpty()) {
                JSONObject variablesJson = new JSONObject(element.getVariables());
                jsonArray.put(ServiceTask.createSetVariableTask(element.getId(), variablesJson));
              } else {
                jsonArray.put(Task.createTask(element.getId(), element.getName()));
              }
            }
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "userTask", "manualTask":
            HumanTaskHandler userTaskHandler = new HumanTaskHandler();
            Map<String, Object> taskDetails1 = new HashMap<>();
            taskDetails1.put("TaskName", element.getName());
            if (!containsElementReference(jsonArray, element.getName())) {
              JSONObject userTask = userTaskHandler.createTask(element.getName(), taskDetails1);
              jsonArray.put(userTask);
            }
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "businessRuleTask":
            BusinessTaskHandler businessTaskHandler = new BusinessTaskHandler();
            Map<String, Object> BusinessTaskDetails = new HashMap<>();
            BusinessTaskDetails.put("TaskName", element.getName());
            jsonArray.put(businessTaskHandler.createTask(element.getId(), BusinessTaskDetails));
            break;

          case "sendTask":
            if (!containsElementReference(jsonArray, element.getId())) {
              jsonArray.put(
                  Task.createHttpTask(
                      element.getId(),
                      element.getName(),
                      element.getHttpTasks().get("url"),
                      element.getHttpTasks().get("method")));
            }
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "receiveTask":
            if (!containsElementReference(jsonArray, element.getId())) {
              jsonArray.put(Task.createWaitTask(element.getId(), element.getName()));
            }
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "intermediateCatchEvent":
            jsonArray.put(
                IntermediateCatchEvent.getIntermediateCatchEvent(
                    element, addedElementChecking, timeZone, messageFlows));
            break;
          case "intermediateThrowEvent":
            jsonArray.put(IntermediateThrowEvent.getIntermediateThrowEvent(element));
            break;
          case "multiInstanceLoopCharacteristics":
            JSONObject dynamicResult = createDynamicTasksJson(element);
            JSONObject dynamicFork = DynamicFork.createDynamicFork(element, dynamicResult);
            JSONObject dynamicJoin = Join.createJoin(element.getId(), Collections.emptyList());
            jsonArray.put(dynamicFork);
            jsonArray.put(dynamicJoin);

            break;
          case "boundaryEvent":
            if (element.getSubType().equals("timerEventDefinition")) {
              if (element.isInterruptingFlag()) {
                String taskName =
                    BoundaryEventUtil.getNameByTaskReferenceName(
                        jsonArray, element.getCondition() + "_ref");
                JSONObject tasDefinition =
                    BoundaryEventUtil.createTasDefinition(taskName, element.getScript());
                String outputFilePath = "TaskDefinition.json";

                try {
                  Path file1 = folderPath.resolve(outputFilePath);
                  Files.write(file1, tasDefinition.toString(2).getBytes());
                } catch (Exception e) {
                  logger.error("{} {}", EXCEPTION_MESSAGE, e.getMessage());
                }
              }
            }
            break;
          case "eventBasedGateway":
            if (element.getSubType().equals("fork")) {
              List<BPMNElement> outgoingElements1 = element.getOutgoingElements();
              String inputValue = "${wait_" + element.getId() + "_ref.input.eventType}";
              JSONObject switchCaseJsonObject =
                  SwitchCase.createEventBaseGatewaySwitchCase(
                      element.getId(), element.getName(), inputValue);
              JSONObject waitTaskJson = createWaitTaskWithInputParameter(element.getId());
              JSONObject eventTaskJson = createEmptyEventTask(element.getId());
              for (BPMNElement outgoing : outgoingElements1) {
                if (outgoing.getSubType() == null || outgoing.getSubType().isEmpty()) {
                  throw new UnsupportedEventBasedTaskException(UNSUPPORTED_TASK_TO_GATEWAY);
                }
                GatewaysDTO gatewaysDTO =
                    SubProcessService.countTasksInPath(
                        outgoing,
                        addedElementChecking,
                        folderPath,
                        doWhileFlag,
                        values,
                        messageFlows,
                        false);
                switchCaseJsonObject
                    .getJSONObject("decisionCases")
                    .put(
                        outgoing.getSubType() + "_" + outgoing.getName(),
                        gatewaysDTO.getJsonArray());
                lastGatewayElement = gatewaysDTO.getLastGatewayId();
              }
              jsonArray.put(eventTaskJson);
              jsonArray.put(waitTaskJson);
              jsonArray.put(switchCaseJsonObject);

              addedElementChecking.add(lastGatewayElement);
            } else if (element.getSubType().equals("join")) {
              addedElementChecking.add(element.getId());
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
                jsonArray.put(
                    EndEvent.createEscalationEndEvent(element.getId(), element.getName()));
                break;
              case "signal":
                jsonArray.put(
                    EndEvent.createSignalEndEvent(
                        element.getId(), element.getName(), element.getEventName()));
                jsonArray.put(
                    EndEvent.waitForSignalMessageToTrigger(
                        element.getId(), element.getName(), element.getEventName()));
                break;
              case "terminate":
                jsonArray.put(EndEvent.createTerminateEndEvent(element.getId(), element.getName()));
                break;
              case "cancel":
                jsonArray.put(EndEvent.createCancelEndEvent(element.getId(), element.getName()));
                break;
              case "none":
                jsonArray.put(EndEvent.createDefaultEndEvent(element.getId(), element.getName()));
                break;

              default:
                break;
            }
            break;
          default:
            break;
        }
      }
      l++;
    }
    return jsonArray;
  }

  public static void traverse(
      BPMNElement element, Set<String> visited, List<BPMNElement> sortedElements) {
    if (!visited.contains(element.getId())) {
      visited.add(element.getId());
      sortedElements.add(element);
      for (BPMNElement next : element.getOutgoingElements()) {
        traverse(next, visited, sortedElements);
      }
    }
  }

  public static GatewaysDTO countTasksInPath(
      BPMNElement currentElement,
      Set<String> addedElementChecking,
      Path folderPath,
      boolean iswhileLoop,
      Map<String, List<BPMNElement>> values,
      Set<String> messageFlows,
      boolean forkJoin) {
    int taskCount = 0;
    JSONArray jsonArray = new JSONArray();
    Queue<BPMNElement> queue = new LinkedList<>();
    queue.add(currentElement);
    String lastElementName = null;
    String lastGatewayName = null;
    boolean lastElement = false;
    BPMNElement lastGatewayElement = null;
    boolean doWhileFlag = false;
    boolean shouldBreak = false;
    String timeZone = "05:30";
    while (!queue.isEmpty()) {
      BPMNElement element = queue.poll();
      JSONObject js;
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
          case "sendTask":
            taskCount++;
            js =
                Task.createHttpTask(
                    element.getId(),
                    element.getName(),
                    element.getHttpTasks().get("url"),
                    element.getHttpTasks().get("method"));
            jsonArray.put(js);
            lastElementName = js.getString("taskReferenceName");
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "subProcess", "transaction":
            jsonArray.put(SubProcess.createSubProcess(element.getId(), element.getName()));
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "callActivity":
            jsonArray.put(SubProcess.createCallActivity(element.getId(), element.getName()));
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "receiveTask":
            taskCount++;
            js = Task.createWaitTask(element.getId(), element.getName());
            jsonArray.put(js);
            lastElementName = js.getString("taskReferenceName");
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "scriptTask":
            taskCount++;
            Map<String, Object> taskDetails = new HashMap<>();
            taskDetails.put("TaskName", element.getName());
            taskDetails.put("value1", "");
            taskDetails.put("value2", "");
            taskDetails.put("expression", element.getScript());
            InlineTaskHandler inlineTaskHandler = new InlineTaskHandler();
            js = inlineTaskHandler.createTask(element.getId(), taskDetails);
            jsonArray.put(js);
            lastElementName = js.getString("taskReferenceName");
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "serviceTask":
            taskCount++;
            if (!containsElementReference(jsonArray, element.getId())) {
              if (!element.getVariables().isEmpty()) {
                JSONObject variablesJson = new JSONObject(element.getVariables());
                js = ServiceTask.createSetVariableTask(element.getId(), variablesJson);
                jsonArray.put(js);
              } else if (!element.getHttpTasks().isEmpty()) {
                js =
                    Task.createHttpTask(
                        element.getId(),
                        element.getName(),
                        element.getHttpTasks().get("url"),
                        element.getHttpTasks().get("method"));
                jsonArray.put(js);
              } else {
                js = Task.createTask(element.getId(), element.getName());
                jsonArray.put(js);
              }
              lastElementName = js.getString("taskReferenceName");
            }
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "boundaryEvent":
            switch (element.getSubType()) {
              case "cancelEventDefinition":
                JSONObject switchCaseJsonObject =
                    SwitchCase.createSwitchCase(element.getId(), element.getName());
                for (BPMNElement outgoing : element.getOutgoingElements()) {
                  GatewaysDTO gatewaysDTO =
                      SubProcessService.countTasksInPath(
                          outgoing,
                          addedElementChecking,
                          folderPath,
                          false,
                          values,
                          messageFlows,
                          false);
                  switchCaseJsonObject
                      .getJSONObject("decisionCases")
                      .put("failed", gatewaysDTO.getJsonArray());
                }
                jsonArray.put(switchCaseJsonObject);

                break;

              case "timerEventDefinition":
                if (element.isInterruptingFlag()) {
                  String taskName =
                      BoundaryEventUtil.getNameByTaskReferenceName(
                          jsonArray, element.getCondition() + "_ref");
                  JSONObject tasDefinition =
                      BoundaryEventUtil.createTasDefinition(taskName, element.getScript());
                  String outputFilePath = "TaskDefinition.json";

                  try {
                    Path file1 = folderPath.resolve(outputFilePath);
                    Files.write(file1, tasDefinition.toString(2).getBytes());
                  } catch (Exception e) {
                    logger.error("{} {}", EXCEPTION_MESSAGE, e.getMessage());
                  }
                }
                break;
              case "signalEventDefinition":
                jsonArray.put(
                    BoundaryTask.createSignalBoundaryEvent(
                        element.getId(), element.getName(), element.getEventName()));
                for (BPMNElement outgoing : element.getOutgoingElements()) {
                  GatewaysDTO gatewaysDTO =
                      SubProcessService.countTasksInPath(
                          outgoing,
                          addedElementChecking,
                          folderPath,
                          false,
                          values,
                          messageFlows,
                          false);
                  for (Object j : gatewaysDTO.getJsonArray()) {
                    jsonArray.put(j);
                  }
                }

                break;
            }

            break;

          case "task":
            taskCount++;
            if (!containsElementReference(jsonArray, element.getId())) {
              js = Task.createTask(element.getId(), element.getName());
              jsonArray.put(js);
              lastElementName = js.getString("taskReferenceName");
            }
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "inclusiveGateway", "complexGateway":
            List<String> joinRefs = new ArrayList<>();
            if (element.getSubType().equals("fork")) {
              JSONObject doWhileJsonObjecteinclusive = null;
              if (doWhileFlag) {
                doWhileJsonObjecteinclusive =
                    DoWhile.createDoWhile(element.getId(), "DoWhile_" + element.getName());
              }
              JSONObject forkJsonObject = Fork.createFork(element.getId(), element.getName());

              JSONArray forkTasksArray = new JSONArray();
              List<BPMNElement> outgoingElements = element.getOutgoingElements();

              for (BPMNElement outgoing : outgoingElements) {
                if (outgoing.getCondition() == null || outgoing.getCondition().isEmpty()) {
                  throw new CommonException("Condition branch name is required for gateways");
                }
                JSONObject switchCaseJsonObject = SwitchCase.createSwitchCase(outgoing.getId(), "");
                GatewaysDTO gatewaysDTO =
                    countTasksInPath(
                        outgoing,
                        addedElementChecking,
                        folderPath,
                        doWhileFlag,
                        values,
                        messageFlows,
                        false);

                if (element.getType().equals("inclusiveGateway")) {
                  switchCaseJsonObject
                      .getJSONObject("decisionCases")
                      .put(outgoing.getCondition(), gatewaysDTO.getJsonArray());
                } else {
                  switchCaseJsonObject
                      .getJSONObject("decisionCases")
                      .put(outgoing.getName(), gatewaysDTO.getJsonArray());
                }
                taskCount += gatewaysDTO.getId();
                joinRefs.add(gatewaysDTO.getLastRef());
                lastGatewayName = gatewaysDTO.getLastGatewayId();
                lastGatewayElement = gatewaysDTO.getLastGatewayElement();
                JSONArray switchTaskArray = new JSONArray();
                switchTaskArray.put(switchCaseJsonObject);
                if (doWhileFlag) {
                  switchCaseJsonObject
                      .getJSONObject("inputParameters")
                      .put("switchCaseValue", "${workflow.variables.condition}");
                }
                forkTasksArray.put(switchTaskArray);
              }

              forkJsonObject.put("forkTasks", forkTasksArray);

              if (doWhileJsonObjecteinclusive != null) {
                doWhileJsonObjecteinclusive.put(
                    "loopOver",
                    new JSONArray()
                        .put(forkJsonObject)
                        .put(Join.createJoin(element.getId(), joinRefs)));
                String taskReferenceName = lastTaskRefName(jsonArray);
                JSONObject variables = new JSONObject();
                variables.put("condition", "${" + taskReferenceName + ".output}");
                JSONObject setVariableTaskExclusiveGateway =
                    ServiceTask.createSetVariableTask(
                        "Set_Variables_" + element.getName(), variables);
                jsonArray.put(setVariableTaskExclusiveGateway);
                jsonArray.put(doWhileJsonObjecteinclusive);
              } else {
                jsonArray.put(forkJsonObject);
                jsonArray.put(Join.createJoin(element.getId(), joinRefs));
              }
              List<BPMNElement> bpmnElements = values.get(element.getId());
              int singleJoin = 0;
              final String joinGatewayId = lastGatewayElement.getId();
              for (Map.Entry<String, List<BPMNElement>> keys : values.entrySet()) {
                if (keys.getValue().stream()
                    .map(BPMNElement::getId)
                    .anyMatch(x -> x.equals(joinGatewayId))) {
                  singleJoin++;
                }
              }
              if (singleJoin > 1) {
                values.remove(element.getId());
                for (BPMNElement bpmnElement : bpmnElements) {
                  if ((bpmnElement.getId().equals(lastGatewayElement.getId()))) {
                    List<BPMNElement> nextElements = bpmnElement.getOutgoingElements();
                    for (BPMNElement bpmnElement1 : nextElements) {
                      if (bpmnElements.stream()
                          .map(BPMNElement::getId)
                          .noneMatch(x -> x.equals(bpmnElement1.getId()))) {
                        addedElementChecking.remove(lastGatewayElement.getId());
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
              if (lastGatewayElement != null
                  && !lastGatewayElement.getOutgoingElements().isEmpty()
                  && lastGatewayElement.getOutgoingElements().stream()
                      .noneMatch(x -> x.getSubType() != null && x.getSubType().equals("join"))) {
                lastElement = false;
                element = lastGatewayElement;
              } else {
                lastElement = true;
              }
              if (!shouldBreak) {
                addedElementChecking.add(lastGatewayName);
              } else {
                lastElement = true;
              }
            } else if (element.getSubType().equals("join")) {
              lastElement = true;
              lastGatewayName = element.getId();
              lastGatewayElement = element;
              addedElementChecking.remove(element.getId());
            }
            break;
          case "exclusiveGateway":
            if (element.getSubType().equals("fork")) {
              JSONObject doWhileJsonObjectexclusive = null;
              if (doWhileFlag) {
                doWhileJsonObjectexclusive =
                    DoWhile.createDoWhile(element.getId(), "DoWhile_" + element.getName());
              }
              List<BPMNElement> outgoingElements = element.getOutgoingElements();
              JSONObject switchCaseJsonObject =
                  SwitchCase.createSwitchCase(element.getId(), element.getName());

              for (BPMNElement outgoing : outgoingElements) {
                if (!element.isGatewayDefaultFlag()) {
                  if (outgoing.getCondition() == null || outgoing.getCondition().isEmpty()) {
                    throw new CommonException(CONDITION_BRANCH_ERROR);
                  }
                  GatewaysDTO gatewaysDTO =
                      SubProcessService.countTasksInPath(
                          outgoing,
                          addedElementChecking,
                          folderPath,
                          doWhileFlag,
                          values,
                          messageFlows,
                          false);
                  switchCaseJsonObject
                      .getJSONObject("decisionCases")
                      .put(outgoing.getCondition(), gatewaysDTO.getJsonArray());
                  lastGatewayElement = gatewaysDTO.getLastGatewayElement();
                  lastGatewayName = gatewaysDTO.getLastGatewayId();
                } else {
                  if (outgoing.getCondition() != null) {
                    GatewaysDTO gatewaysDTO =
                        SubProcessService.countTasksInPath(
                            outgoing,
                            addedElementChecking,
                            folderPath,
                            doWhileFlag,
                            values,
                            messageFlows,
                            false);
                    switchCaseJsonObject
                        .getJSONObject("decisionCases")
                        .put(outgoing.getCondition(), gatewaysDTO.getJsonArray());
                    lastGatewayElement = gatewaysDTO.getLastGatewayElement();
                    lastGatewayName = gatewaysDTO.getLastGatewayId();
                  } else {
                    GatewaysDTO gatewaysDTO =
                        SubProcessService.countTasksInPath(
                            outgoing,
                            addedElementChecking,
                            folderPath,
                            doWhileFlag,
                            values,
                            messageFlows,
                            false);
                    JSONArray defaultJsonArray = new JSONArray(gatewaysDTO.getJsonArray());
                    switchCaseJsonObject.getJSONArray("defaultCase").putAll(defaultJsonArray);
                    lastGatewayElement = gatewaysDTO.getLastGatewayElement();
                    lastGatewayName = gatewaysDTO.getLastGatewayId();
                  }
                }
              }
              if (doWhileJsonObjectexclusive != null) {
                doWhileJsonObjectexclusive.put(
                    "loopOver", new JSONArray().put(switchCaseJsonObject));
                String taskReferenceName = lastTaskRefName(jsonArray);
                JSONObject variables = new JSONObject();
                variables.put("condition", "${" + taskReferenceName + ".output}");
                JSONObject setVariableTaskExclusiveGateway =
                    ServiceTask.createSetVariableTask(
                        "Set_Variables_" + element.getName(), variables);
                switchCaseJsonObject
                    .getJSONObject("inputParameters")
                    .put("switchCaseValue", "${workflow.variables.condition}");
                jsonArray.put(setVariableTaskExclusiveGateway);
                jsonArray.put(doWhileJsonObjectexclusive);
              } else {
                jsonArray.put(switchCaseJsonObject);
              }
              List<BPMNElement> bpmnElements = values.get(element.getId());
              int singleJoin = 0;
              final String joinGatewayId = lastGatewayName;
              for (Map.Entry<String, List<BPMNElement>> keys : values.entrySet()) {
                if (keys.getValue().stream()
                    .map(BPMNElement::getId)
                    .anyMatch(x -> x.equals(joinGatewayId))) {
                  singleJoin++;
                }
              }
              if (singleJoin > 1) {
                values.remove(element.getId());
                for (BPMNElement bpmnElement : bpmnElements) {
                  if ((bpmnElement.getId().equals(lastGatewayName))) {
                    List<BPMNElement> nextElements = bpmnElement.getOutgoingElements();
                    for (BPMNElement bpmnElement1 : nextElements) {
                      if (bpmnElements.stream()
                          .map(BPMNElement::getId)
                          .noneMatch(x -> x.equals(bpmnElement1.getId()))) {
                        addedElementChecking.remove(lastGatewayName);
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
              if (lastGatewayElement != null
                  && !lastGatewayElement.getOutgoingElements().isEmpty()
                  && lastGatewayElement.getOutgoingElements().stream()
                      .noneMatch(x -> x.getSubType() != null && x.getSubType().equals("join"))) {
                lastElement = false;
                element = lastGatewayElement;
              } else {
                lastElement = true;
              }

              if (!shouldBreak) {
                addedElementChecking.add(lastGatewayName);
              } else {
                lastElement = true;
              }
            } else if (element.getSubType().equals("join")) {
              lastElement = true;
              lastGatewayName = element.getId();
              lastGatewayElement = element;
              addedElementChecking.remove(element.getId());
            }
            break;

          case "endEvent":
            taskCount++;
            js =
                switch (element.getSubType()) {
                  case "error" -> EndEvent.createErrorEndEvent(element.getId(), element.getName());
                  case "message" ->
                      EndEvent.createMessageEndEvent(element.getId(), element.getName());
                  case "escalation" ->
                      EndEvent.createEscalationEndEvent(element.getId(), element.getName());
                  case "signal" ->
                      EndEvent.createSignalEndEvent(
                          element.getId(), element.getName(), element.getEventName());
                  case "compensate" ->
                      EndEvent.createCompensateEndEvent(element.getId(), element.getName());
                  case "terminate" ->
                      EndEvent.createTerminateEndEvent(element.getId(), element.getName());
                  case "cancel" ->
                      EndEvent.createCancelEndEvent(element.getId(), element.getName());
                  case "script" ->
                      EndEvent.createInlineEndEvent(element.getId(), element.getName());
                  case "none" ->
                      (values.size() == 1
                                  && values.containsKey("boundary")
                                  && values.get("boundary").stream()
                                      .anyMatch(x -> x.getId().equals("boundary")))
                              || forkJoin
                          ? EndEvent.createBoundaryEndEvent(element.getId(), element.getName())
                          : EndEvent.createDefaultEndEvent(element.getId(), element.getName());

                  default -> {
                    logger.error("Unsupported end event subtype: {}", element.getSubType());
                    yield null;
                  }
                };
            if (js != null) {
              jsonArray.put(js);
              if (element.getSubType().equals("signal")) {
                jsonArray.put(
                    EndEvent.waitForSignalMessageToTrigger(
                        element.getId(), element.getName(), element.getEventName()));
              }
              lastElementName = js.getString("taskReferenceName");
            }
            break;
          case "intermediateCatchEvent":
            taskCount++;
            js =
                IntermediateCatchEvent.getIntermediateCatchEvent(
                    element, addedElementChecking, timeZone, messageFlows);
            jsonArray.put(js);
            lastElementName = js.getString("taskReferenceName");
            break;
          case "intermediateThrowEvent":
            taskCount++;
            js = IntermediateThrowEvent.getIntermediateThrowEvent(element);
            jsonArray.put(js);
            break;
          case "businessRuleTask":
            taskCount++;
            BusinessTaskHandler businessTaskHandler = new BusinessTaskHandler();
            Map<String, Object> BusinessTaskDetails = new HashMap<>();
            BusinessTaskDetails.put("TaskName", element.getName());
            jsonArray.put(businessTaskHandler.createTask(element.getId(), BusinessTaskDetails));
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;

          case "multiInstanceLoopCharacteristics":
            JSONObject dynamicResult = createDynamicTasksJson(element);
            JSONObject dynamicFork = DynamicFork.createDynamicFork(element, dynamicResult);
            JSONObject dynamicJoin = Join.createJoin(element.getId(), Collections.emptyList());
            jsonArray.put(dynamicFork);
            jsonArray.put(dynamicJoin);
            break;
          case "userTask", "manualTask":
            taskCount++;
            HumanTaskHandler userTaskHandler = new HumanTaskHandler();
            Map<String, Object> taskDetails1 = new HashMap<>();
            taskDetails1.put("TaskName", element.getName());
            if (!containsElementReference(jsonArray, element.getName())) {
              JSONObject userTask = userTaskHandler.createTask(element.getName(), taskDetails1);
              jsonArray.put(userTask);
              lastElementName = userTask.getString("taskReferenceName");
            }
            BoundaryEventUtil.createBoundaryEvent(
                element, jsonArray, addedElementChecking, folderPath, messageFlows, timeZone);
            break;
          case "eventBasedGateway":
            if (element.getSubType().equals("fork")) {
              List<BPMNElement> outgoingElements = element.getOutgoingElements();
              String inputValue = "${wait_" + element.getId() + "_ref.input.eventType}";
              JSONObject switchCaseJsonObject =
                  SwitchCase.createEventBaseGatewaySwitchCase(
                      element.getId(), element.getName(), inputValue);
              JSONObject waitTaskJson = createWaitTaskWithInputParameter(element.getId());
              JSONObject eventTaskJson = createEmptyEventTask(element.getId());
              for (BPMNElement outgoing : outgoingElements) {
                if (outgoing.getSubType() == null || outgoing.getSubType().isEmpty()) {
                  throw new UnsupportedEventBasedTaskException(UNSUPPORTED_TASK_TO_GATEWAY);
                }
                GatewaysDTO gatewaysDTO =
                    SubProcessService.countTasksInPath(
                        outgoing,
                        addedElementChecking,
                        folderPath,
                        doWhileFlag,
                        values,
                        messageFlows,
                        false);
                switchCaseJsonObject
                    .getJSONObject("decisionCases")
                    .put(
                        outgoing.getSubType() + "_" + outgoing.getName(),
                        gatewaysDTO.getJsonArray());
                lastGatewayElement = gatewaysDTO.getLastGatewayElement();
                lastGatewayName = gatewaysDTO.getLastGatewayId();
              }
              jsonArray.put(eventTaskJson);
              jsonArray.put(waitTaskJson);
              jsonArray.put(switchCaseJsonObject);
              List<BPMNElement> bpmnElements = values.get(element.getId());
              int singleJoin = 0;
              final String joinGatewayId = lastGatewayName;
              for (Map.Entry<String, List<BPMNElement>> keys : values.entrySet()) {
                if (keys.getValue().stream()
                    .map(BPMNElement::getId)
                    .anyMatch(x -> x.equals(joinGatewayId))) {
                  singleJoin++;
                }
              }
              if (singleJoin > 1) {
                values.remove(element.getId());
                for (BPMNElement bpmnElement : bpmnElements) {
                  if ((bpmnElement.getId().equals(lastGatewayName))) {
                    List<BPMNElement> nextElements = bpmnElement.getOutgoingElements();
                    for (BPMNElement bpmnElement1 : nextElements) {
                      if (bpmnElements.stream()
                          .map(BPMNElement::getId)
                          .noneMatch(x -> x.equals(bpmnElement1.getId()))) {
                        addedElementChecking.remove(lastGatewayName);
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
              if (lastGatewayElement != null
                  && !lastGatewayElement.getOutgoingElements().isEmpty()
                  && lastGatewayElement.getOutgoingElements().stream()
                      .noneMatch(x -> x.getSubType() != null && x.getSubType().equals("join"))) {
                lastElement = false;
                element = lastGatewayElement;
              } else {
                lastElement = true;
              }

              if (!shouldBreak) {
                addedElementChecking.add(lastGatewayName);
              } else {
                lastElement = true;
              }
            } else if (element.getSubType().equals("join")) {
              lastElement = true;
              lastGatewayName = element.getId();
              lastGatewayElement = element;
              addedElementChecking.remove(element.getId());
            }
            break;
          case "parallelGateway":
            taskCount++;
            if (element.getSubType().equals("fork")) {
              JSONObject parallelForkObject = Fork.createFork(element.getId(), element.getName());
              JSONArray parallelTasks = new JSONArray();
              List<BPMNElement> parallelOutgoing = element.getOutgoingElements();
              for (BPMNElement outElements : parallelOutgoing) {
                GatewaysDTO gatewaysDTO =
                    countTasksInPath(
                        outElements,
                        addedElementChecking,
                        folderPath,
                        false,
                        values,
                        messageFlows,
                        true);
                lastGatewayElement = gatewaysDTO.getLastGatewayElement();
                parallelTasks.put(gatewaysDTO.getJsonArray());
                lastGatewayName = gatewaysDTO.getLastGatewayId();
              }
              parallelForkObject.put("forkTasks", parallelTasks);
              jsonArray.put(parallelForkObject);
              List<BPMNElement> bpmnElements = values.get(element.getId());
              int singleJoin = 0;
              final String joinGatewayId = lastGatewayName;
              for (Map.Entry<String, List<BPMNElement>> keys : values.entrySet()) {
                if (keys.getValue().stream()
                    .map(BPMNElement::getId)
                    .anyMatch(x -> x.equals(joinGatewayId))) {
                  singleJoin++;
                }
              }
              if (singleJoin > 1) {
                values.remove(element.getId());
                for (BPMNElement bpmnElement : bpmnElements) {
                  if ((bpmnElement.getId().equals(lastGatewayName))) {
                    List<BPMNElement> nextElements = bpmnElement.getOutgoingElements();
                    for (BPMNElement bpmnElement1 : nextElements) {
                      if (bpmnElements.stream()
                          .map(BPMNElement::getId)
                          .noneMatch(x -> x.equals(bpmnElement1.getId()))) {
                        addedElementChecking.remove(lastGatewayName);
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
              JSONObject joinJsonObject = Join.createJoin(element.getId(), Collections.emptyList());
              jsonArray.put(joinJsonObject);
              if (lastGatewayElement != null
                  && !lastGatewayElement.getOutgoingElements().isEmpty()
                  && lastGatewayElement.getOutgoingElements().stream()
                      .noneMatch(x -> x.getSubType() != null && x.getSubType().equals("join"))) {
                lastElement = false;
                element = lastGatewayElement;
              } else {
                lastElement = true;
              }
              if (!shouldBreak) {
                addedElementChecking.add(lastGatewayName);
              } else {
                lastElement = true;
              }
            } else if (element.getSubType().equals("join")) {
              lastElement = true;
              lastGatewayName = element.getId();
              lastGatewayElement = element;
              addedElementChecking.remove(element.getId());
            }
            break;
        }
      }

      if (!lastElement) {
        queue.addAll(element.getOutgoingElements());
      }

      if (element.getTargetElementDoWhile() != null) {
        JSONObject loopCondition = new JSONObject();
        loopCondition.put("condition", "");
        JSONObject jsonSetVariable =
            ServiceTask.createSetVariableTask("set_variable_" + element.getName(), loopCondition);
        jsonArray.put(jsonSetVariable);
        iswhileLoop = false;
      }
    }
    if (iswhileLoop) {
      JSONObject exitCondition = new JSONObject();
      exitCondition.put("exitLoop", "exit");
      JSONObject jsonSetVariable =
          ServiceTask.createSetVariableTask("Exit_" + currentElement.getName(), exitCondition);
      jsonArray.put(jsonSetVariable);
    }

    return new GatewaysDTO(
        taskCount, jsonArray, lastElementName, lastGatewayName, lastGatewayElement);
  }

  public static String setOutgoingElement(
      String startEventId, Map<String, String[]> flows, Map<String, BPMNElement> elementTaskMaps) {
    Set<String> outgoingIds = new HashSet<>();
    Set<String> incomingIds = new HashSet<>();
    List<String> gateways =
        Arrays.asList("complexGateway", "exclusiveGateway", "inclusiveGateway", "parallelGateway");
    for (String[] flow : flows.values()) {
      BPMNElement source = elementTaskMaps.get(flow[0]);
      BPMNElement target = elementTaskMaps.get(flow[1]);
      outgoingIds.add(target.getId());
      incomingIds.add(source.getId());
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
    if (startEventId == null) {
      startEventId = incomingIds.stream().filter(outgoingIds::add).findFirst().orElseThrow(null);
    }

    return startEventId;
  }

  public static void setConditionalElement(
      List<Element> sequenceElements, Map<String, BPMNElement> elementTaskMaps) {

    for (Element e : sequenceElements) {

      if (!e.getAttribute("name").isEmpty()) {
        NodeList conditionExpressions = e.getElementsByTagName("bpmn:conditionExpression");
        if (conditionExpressions.getLength() == 0) {
          conditionExpressions = e.getElementsByTagName("bpmn2:conditionExpression");
        }
        if (conditionExpressions.getLength() == 0) {
          conditionExpressions = e.getElementsByTagName("conditionExpression");
        }

        if (conditionExpressions.getLength() > 0) {
          Element conditionExpression = (Element) conditionExpressions.item(0);

          String xsiType = conditionExpression.getAttribute("xsi:type");
          if ("bpmn:tFormalExpression".equals(xsiType)
              || "bpmn2:tFormalExpression".equals(xsiType)
              || "tFormalExpression".equals(xsiType)) {
            String condition = conditionExpression.getTextContent().trim();
            BPMNElement condElement = elementTaskMaps.get(e.getAttribute("targetRef"));
            if (condition.isEmpty()) {
              throw new CommonException("Condition for gateway is required");
            }
            condElement.setCondition(condition);
          }
        }
      } else {
        NodeList conditionExpressions = e.getElementsByTagName("bpmn:conditionExpression");
        if (conditionExpressions.getLength() == 0) {
          conditionExpressions = e.getElementsByTagName("bpmn2:conditionExpression");
        }
        if (conditionExpressions.getLength() == 0) {
          conditionExpressions = e.getElementsByTagName("conditionExpression");
        }
        if (conditionExpressions.getLength() > 0) {
          throw new CommonException(CONDITION_BRANCH_ERROR);
        }
      }
    }
  }
}
