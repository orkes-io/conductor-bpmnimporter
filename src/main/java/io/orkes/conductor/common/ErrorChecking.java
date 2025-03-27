package io.orkes.conductor.common;

import java.util.Map;

import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import io.orkes.conductor.exceptionhandle.exception.UnlinkedTasksException;
import io.orkes.conductor.model.BPMNElement;

public class ErrorChecking {

  public static boolean unlinkedTasks(Element element) {
    NodeList childNodes = element.getChildNodes();
    int incoming = 0;
    int outGoing = 0;
    for (int j = 0; j < childNodes.getLength(); j++) {
      Node childNode = childNodes.item(j);
      if (childNode.getNodeType() == Node.ELEMENT_NODE) {
        Element childElement = (Element) childNode;
        String childTagName =
            childElement.getTagName().contains(":")
                ? childElement.getTagName().split(":")[1]
                : childElement.getTagName();
        if (childTagName.equals("incoming")) {
          incoming++;
        } else if (childTagName.equals("outgoing")) {
          outGoing++;
        }
      }
    }
    if (incoming == 0) {
      // unlinked tasks
      return true;
    }
    // task with end event
    return outGoing == 0;
  }

  public static boolean multipleJoiningTasks(Element element) {
    NodeList childNodes = element.getChildNodes();
    int incoming = 0;
    for (int j = 0; j < childNodes.getLength(); j++) {
      Node childNode = childNodes.item(j);
      if (childNode.getNodeType() == Node.ELEMENT_NODE) {
        Element childElement = (Element) childNode;
        String childTagName =
            childElement.getTagName().contains(":")
                ? childElement.getTagName().split(":")[1]
                : childElement.getTagName();
        if (childTagName.equals("incoming")) {
          incoming++;
        }
      }
    }
    // multiple joining task
    return incoming > 1;
  }

  public static boolean unlinkedStart(Element element) {
    NodeList childNodes = element.getChildNodes();
    int outGoing = 0;
    for (int j = 0; j < childNodes.getLength(); j++) {
      Node childNode = childNodes.item(j);
      if (childNode.getNodeType() == Node.ELEMENT_NODE) {
        Element childElement = (Element) childNode;
        String childTagName =
            childElement.getTagName().contains(":")
                ? childElement.getTagName().split(":")[1]
                : childElement.getTagName();
        if (childTagName.equals("outgoing")) {
          outGoing++;
        }
      }
    }
    // multiple joining task
    return outGoing == 0;
  }

  public static void unlinkedSequenceFlow(
      Map<String, String[]> flows, Map<String, BPMNElement> elementTaskMaps) {
    for (String[] flow : flows.values()) {
      BPMNElement source = elementTaskMaps.get(flow[0]);
      BPMNElement target = elementTaskMaps.get(flow[1]);
      if (target == null && source != null) {
        if (source.getType().endsWith("Gateway")) {
          throw new UnlinkedTasksException("Unlinked gateway event founded");
        } else {
          throw new UnlinkedTasksException("Unlinked task event founded");
        }
      }
    }
  }
}
