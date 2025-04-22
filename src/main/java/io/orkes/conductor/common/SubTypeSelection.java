package io.orkes.conductor.common;

import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import java.time.Duration;
import java.time.temporal.ChronoUnit;

public class SubTypeSelection {

    public static String processingSubType(Element element) {
        NodeList childNodes = element.getChildNodes();
        String subType = "none";
        for (int j = 0; j < childNodes.getLength(); j++) {
            Node childNode = childNodes.item(j);
            if (childNode.getNodeType() == Node.ELEMENT_NODE && subType.equals("none")) {
                Element childElement = (Element) childNode;
                String childTagName = childElement.getTagName().contains(":") ? childElement.getTagName().split(":")[1] : childElement.getTagName();
                if (childTagName.equals("extensionElements")) {
                    subType = processingExtensionElement(childElement, subType);
                } else {
                    subType = getSubType(childTagName);
                }
            }
        }
        return subType;
    }

    public static String getSubType(String name) {
        return switch (name) {
            case "timerEventDefinition" -> "timer";
            case "messageEventDefinition" -> "message";
            case "conditionalEventDefinition" -> "conditional";
            case "signalEventDefinition" -> "signal";
            case "errorEventDefinition" -> "error";
            case "escalationEventDefinition" -> "escalation";
            case "compensateEventDefinition" -> "compensate";
            case "terminateEventDefinition" -> "terminate";
            case "linkEventDefinition" -> "link";
            case "cancelEventDefinition" -> "cancel";
            default -> "none";
        };
    }

    public static String processingExtensionElement(Element element, String subType) {
        NodeList childNodes = element.getChildNodes();
        for (int j = 0; j < childNodes.getLength(); j++) {
            Node childNode = childNodes.item(j);
            if (childNode.getNodeType() == Node.ELEMENT_NODE && subType.equals("none")) {
                Element childElement = (Element) childNode;
                String childTagName = childElement.getTagName().contains(":") ? childElement.getTagName().split(":")[1] : childElement.getTagName();
                if (childTagName.equals("script")) {
                    subType = childTagName;
                } else {
                    subType = processingExtensionElement(childElement, subType);
                }
            }
        }
        return subType;
    }

public static String timerEventProcessing(Element element) {
    NodeList childNodes = element.getChildNodes();
    String timeValue = null;
    for (int j = 0; j < childNodes.getLength(); j++) {
        Node childNode = childNodes.item(j);
        if (childNode.getNodeType() == Node.ELEMENT_NODE) {
            Element childElement = (Element) childNode;
            String childTagName = childElement.getTagName().contains(":")
                    ? childElement.getTagName().split(":")[1]
                    : childElement.getTagName();

            timeValue = switch (childTagName) {
                case "timerEventDefinition" -> timerEventProcessing(childElement);
                case "timeDate", "timeCycle" -> childElement.getTextContent();
                case "timeDuration" -> {
                    String content = childElement.getTextContent().trim();
                    if (content.isEmpty()) {
                        yield null;  // Return null for empty duration
                    }

                    Duration duration;
                    try {
                        duration = Duration.parse(content);
                    } catch (Exception e) {

                        yield null;
                    }
                    long days = duration.toDays();
                    long hours = duration.minusDays(days).toHours();
                    long minutes = duration.minusDays(days).minusHours(hours).toMinutes();
                    long seconds = duration.minusDays(days).minusHours(hours).minusMinutes(minutes).getSeconds();
                    StringBuilder result = new StringBuilder();
                    if (days > 0) result.append(days).append(" days ");
                    if (hours > 0) result.append(hours).append(" hours ");
                    if (minutes > 0) result.append(minutes).append(" minutes ");
                    if (seconds > 0) result.append(seconds).append(" seconds");

                    yield result.toString().trim();
                }
                default -> timeValue;
            };
        }
    }
    return timeValue;
}

    public static String timerEventTypeProcessing(Element element) {
        NodeList childNodes = element.getChildNodes();
        String timeValue = null;
        for (int j = 0; j < childNodes.getLength(); j++) {
            Node childNode = childNodes.item(j);
            if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                Element childElement = (Element) childNode;
                String childTagName = childElement.getTagName().contains(":") ? childElement.getTagName().split(":")[1] : childElement.getTagName();
                timeValue = switch (childTagName) {
                    case "timerEventDefinition" -> timerEventTypeProcessing(childElement);
                    case "timeDate" -> "timeDate";
                    case "timeDuration" -> "timeDuration";
                    default -> timeValue;
                };
            }
        }
        return timeValue;
    }

    public static String signalEventTypeProcessing(Element element) {
        NodeList childNodes = element.getChildNodes();
        String ref = null;
        for (int j = 0; j < childNodes.getLength(); j++) {
            Node childNode = childNodes.item(j);
            if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                Element childElement = (Element) childNode;
                String childTagName = childElement.getTagName().contains(":") ? childElement.getTagName().split(":")[1] : childElement.getTagName();
                System.out.println(childTagName);
                if (childTagName.equals("signalEventDefinition")){
                    ref = childElement.getAttribute("signalRef");
                }
            }
        }
        return ref;
    }

    public static Element multiInstanceProcessing(Element element) {
        NodeList childNodes = element.getChildNodes();
        Element ref = null;
        for (int j = 0; j < childNodes.getLength(); j++) {
            Node childNode = childNodes.item(j);
            if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                Element childElement = (Element) childNode;
                String childTagName = childElement.getTagName().contains(":") ? childElement.getTagName().split(":")[1] : childElement.getTagName();
                if (childTagName.equals("multiInstanceLoopCharacteristics")){
                    ref = childElement;
                }
            }
        }
        return ref;
    }
}