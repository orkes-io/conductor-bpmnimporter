package io.orkes.conductor.task;

import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

public class InclusiveGateway {

    public static boolean checkIncomingGateway(Element element) {
        NodeList childNodes = element.getChildNodes();
        int incoming = 0;
        int outGoing = 0;
        for (int j = 0; j < childNodes.getLength(); j++) {
            Node childNode = childNodes.item(j);
            if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                Element childElement = (Element) childNode;
                String childTagName = childElement.getTagName().contains(":") ? childElement.getTagName().split(":")[1] : childElement.getTagName();
                if (childTagName.equals("incoming")) {
                    incoming++;
                } else if (childTagName.equals("outgoing")) {
                    outGoing++;
                }
            }
        }
        return incoming < outGoing;
    }

    public static int countIncomingGateway(Element element) {
        NodeList childNodes = element.getChildNodes();
        int incoming = 0;
        for (int j = 0; j < childNodes.getLength(); j++) {
            Node childNode = childNodes.item(j);
            if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                Element childElement = (Element) childNode;
                String childTagName = childElement.getTagName().contains(":") ? childElement.getTagName().split(":")[1] : childElement.getTagName();
                if (childTagName.equals("incoming")) {
                    incoming++;
                }
            }
        }
        return incoming;
    }
}