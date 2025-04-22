package io.orkes.conductor.task;

import io.orkes.conductor.model.BPMNElement;
import org.json.JSONObject;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

public class IntermediateThrowEvent {
    public static JSONObject getIntermediateThrowEvent(BPMNElement element) {
        return switch (element.getSubType()) {
            case "message" -> createMessageIntermediateThrowEvent(element.getId(), element.getName());
            case "escalation" -> createEscalationIntermediateThrowEvent(element.getId(), element.getName());
            case "signal" -> createSignalIntermediateThrowEvent(element.getId(), element.getName());
            case "link" -> createLinkIntermediateThrowEvent(element.getId(), element.getName());
            case "none"->createNonIntermediateThrowEvent(element.getId(),element.getName());
            default -> createIntermediateThrowEvent(element.getId(), element.getName());
        };
    }

    private static JSONObject createNonIntermediateThrowEvent(String id, String name) {
        return new JSONObject()
                .put("name", "event "+name)
                .put("taskReferenceName", "event "+id+ "_ref")
                .put("type", "EVENT")
                .put("sink", "update with kafka value")
                .put("inputParameters", new JSONObject()
                        .put("_schema", "update with _schema value")
                        .put("update with key used inside schema", "${workflow.workflowId}"));
    }

    private static JSONObject createIntermediateThrowEvent(String id, String name) {
        return new JSONObject();
    }

    private static JSONObject createEscalationIntermediateThrowEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_link_intermediate_throw")
                .put("type", "SIMPLE");
    }

    private static JSONObject createSignalIntermediateThrowEvent(String id, String name) {
        return new JSONObject()
                .put("name", "event_"+name)
                .put("taskReferenceName", "event_"+name+ "_ref")
                .put("type", "EVENT")
                .put("sink", "update with kafka value")
                .put("inputParameters", new JSONObject()
                        .put("_schema", "update with _schema value")
                        .put("update with key used inside schema", "${workflow.workflowId}"));
    }

    private static JSONObject createLinkIntermediateThrowEvent(String id, String name) {
        return new JSONObject()
                .put("name", name)
                .put("taskReferenceName", id + "_link_intermediate_throw")
                .put("type", "SIMPLE");
    }

    private static JSONObject createMessageIntermediateThrowEvent(String id, String name) {
        return new JSONObject()
                .put("name", "event_"+name)
                .put("taskReferenceName", "event_"+name+ "_ref")
                .put("type", "EVENT")
                .put("sink", "update with kafka value")
                .put("inputParameters", new JSONObject()
                        .put("_schema", "update with _schema value")
                        .put("update with key used inside schema", "${workflow.workflowId}"));
    }



    public static String getCompensationTaskName(Element intermediateThrowEvent) {
        Document document = intermediateThrowEvent.getOwnerDocument(); // Get the document

        String tagName = intermediateThrowEvent.getTagName().contains(":") ?
                intermediateThrowEvent.getTagName().split(":")[1] : intermediateThrowEvent.getTagName();
        if (!"intermediateThrowEvent".equals(tagName)) {
            return ""; // Not an intermediate throw event
        }

        // Get the incoming flow ID
        NodeList incomingNodes = intermediateThrowEvent.getElementsByTagName("bpmn2:incoming");
        if (incomingNodes.getLength() == 0) {
            incomingNodes = intermediateThrowEvent.getElementsByTagName("bpmn:incoming");
            if (incomingNodes.getLength()==0) {
                incomingNodes = intermediateThrowEvent.getElementsByTagName("incoming");
            }
        }
        if (incomingNodes.getLength() > 0) {
            String incomingFlowId = incomingNodes.item(0).getTextContent();

            // Find the sequenceFlow with the matching ID
            NodeList sequenceFlows = document.getElementsByTagName("bpmn2:sequenceFlow");
            if (sequenceFlows.getLength() == 0) {
                sequenceFlows = document.getElementsByTagName("bpmn:sequenceFlow");
                if (sequenceFlows.getLength()==0){
                sequenceFlows = document.getElementsByTagName("sequenceFlow");}
            }
            for (int i = 0; i < sequenceFlows.getLength(); i++) {
                Element sequenceFlow = (Element) sequenceFlows.item(i);
                if (incomingFlowId.equals(sequenceFlow.getAttribute("id"))) {
                    return sequenceFlow.getAttribute("sourceRef");
                }
            }
        }
        return "";
    }



}
