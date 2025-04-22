package io.orkes.conductor.common;

import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;


public class IntermediateEventUtil {
    public static String getConditionFromIntermediateCatchEvent(Element element) {
        NodeList childNodes = element.getChildNodes();
        for (int i = 0; i < childNodes.getLength(); i++) {
            Node childNode = childNodes.item(i);
            if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                Element childElement = (Element) childNode;
                String childTagName = childElement.getTagName().contains(":") ?
                        childElement.getTagName().split(":")[1] :
                        childElement.getTagName();

                // Check if the child is a conditionalEventDefinition
                if ("conditionalEventDefinition".equals(childTagName)) {
                    NodeList conditionNodes = childElement.getChildNodes();
                    for (int j = 0; j < conditionNodes.getLength(); j++) {
                        Node conditionNode = conditionNodes.item(j);
                        if (conditionNode.getNodeType() == Node.ELEMENT_NODE) {
                            Element conditionElement = (Element) conditionNode;
                            String conditionTagName = conditionElement.getTagName().contains(":") ?
                                    conditionElement.getTagName().split(":")[1] :
                                    conditionElement.getTagName();

                            // Check if the child is a condition element
                            if ("condition".equals(conditionTagName)) {
                                return conditionElement.getTextContent().trim();
                            }
                        }
                    }
                }
            }
        }
        return "";
    }


}
