package io.orkes.conductor.common;

import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

public class ErrorChecking {

    public static boolean unlinkedTasks(Element element){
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
        if (incoming == 0){
            // unlinked tasks
            return true;
        }
        // task with end event
        return outGoing == 0;
    }

    public static boolean multipleJoiningTasks(Element element){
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
        // multiple joining task
        return incoming > 1;
    }

    public static boolean unlinkedStart(Element element){
        NodeList childNodes = element.getChildNodes();
        int outGoing = 0;
        for (int j = 0; j < childNodes.getLength(); j++) {
            Node childNode = childNodes.item(j);
            if (childNode.getNodeType() == Node.ELEMENT_NODE) {
                Element childElement = (Element) childNode;
                String childTagName = childElement.getTagName().contains(":") ? childElement.getTagName().split(":")[1] : childElement.getTagName();
                if (childTagName.equals("outgoing")) {
                    outGoing++;
                }
            }
        }
        // multiple joining task
        return outGoing == 0;
    }



}
