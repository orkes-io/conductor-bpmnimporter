package io.orkes.conductor.common;

import java.util.Set;

public class UnSupportedTasks {

    public static void getUnsupportedTasks(Set<String> unsupportedTasks, String event, String tagName) {
         switch (event) {
            case "startEvent":
                if (tagName.endsWith("EventDefinition")) {
                    switch (tagName) {
                        case "timerEventDefinition", "messageEventDefinition",
                             "conditionalEventDefinition", "signalEventDefinition":
                            break;
                        default:
                            unsupportedTasks.add(tagName);
                            break;
                    }
                }
                break;
            case "userTask", "receiveTask", "businessRuleTask", "task", "inclusiveGateway",
                 "serviceTask", "BPMNDiagram", "sequenceFlow", "parallelGateway",
                 "multiInstanceLoopCharacteristics", "sendTask", "transaction",
                 "callActivity", "subProcess", "scriptTask", "exclusiveGateway", "definitions", "process",
                 "extensionElements", "subscription", "incoming", "outgoing", "documentation", "properties",
                 "association","timeDuration","escalation","error","message",
                 "textAnnotation","inputOutput","script","manualTask","executionListeners","formData","formField","signal","executionListener",
                    "condition","map","inputParameter","taskDefinition","calledElement","timeDate","property","complexGateway","eventBasedGateway":
                break;
            case "endEvent":
                if (tagName.endsWith("EventDefinition")) {
                    switch (tagName) {
                        case "messageEventDefinition",
                             "signalEventDefinition", "errorEventDefinition",
                             "terminateEventDefinition", "cancelEventDefinition",
                             "escalationEventDefinition":
                            break;
                        default:
                            unsupportedTasks.add(tagName);
                            break;
                    }
                }
                break;
             case "intermediateCatchEvent":
                 if (tagName.endsWith("EventDefinition")) {
                     switch (tagName) {
                         case "conditionalEventDefinition",
                              "escalationEventDefinition", "compensateEventDefinition",
                              "messageEventDefinition", "timerEventDefinition", "signalEventDefinition":
                             break;
                         default:
                             unsupportedTasks.add(tagName);
                             break;
                     }
                 }
                 break;
             case "intermediateThrowEvent":
                 if (tagName.endsWith("EventDefinition")) {
                     switch (tagName) {
                         case "conditionalEventDefinition",
                              "escalationEventDefinition", "compensateEventDefinition",
                              "messageEventDefinition", "signalEventDefinition":
                             break;
                         default:
                             unsupportedTasks.add(tagName);
                             break;
                     }
                 }
                 break;
            case "boundaryEvent":
                if (tagName.endsWith("EventDefinition")) {
                    switch (tagName) {
                        case "conditionalEventDefinition",
                             "cancelEventDefinition", "compensateEventDefinition","messageEventDefinition",
                             "errorEventDefinition", "timerEventDefinition","signalEventDefinition","escalationEventDefinition":
                            break;
                        default:
                            unsupportedTasks.add(tagName);
                            break;
                    }
                }
                break;
            default:
                unsupportedTasks.add(event);
                break;
        }

    }

}
