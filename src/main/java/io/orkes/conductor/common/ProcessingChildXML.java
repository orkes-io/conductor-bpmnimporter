package io.orkes.conductor.common;

import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import java.util.*;

public class ProcessingChildXML {



    public static String xmlSplitByColon(String value) {
        return value.contains(":") ? value.split(":")[1] : value;
    }

    public static Map<String, String> getHttpParameterValues(NodeList parameterNodes) {
        Map<String, String> inputParameters = new HashMap<>();
        for (int k = 0; k < parameterNodes.getLength(); k++) {
            Node extensionElementsChild = parameterNodes.item(k);
            String f = ProcessingChildXML.xmlSplitByColon(extensionElementsChild.getNodeName());

            if (f.equals("inputOutput")) {
                NodeList inputOutputChildNodes = extensionElementsChild.getChildNodes();
                for (int l = 0; l < inputOutputChildNodes.getLength(); l++) {
                    Node inputOutputChild = inputOutputChildNodes.item(l);
                    String a = ProcessingChildXML.xmlSplitByColon(inputOutputChild.getNodeName());
                    if (a.equals("inputParameter")) {
                        String parameterName = inputOutputChild.getAttributes().getNamedItem("name").getNodeValue();
                        String parameterValue = inputOutputChild.getTextContent();
                        inputParameters.put(parameterName, parameterValue);
                    }
                }
            }
        }
        return inputParameters;
    }

    public static Map<String, String> getUrlAndMethodFromServiceTask(NodeList parameterNodes) {
        Map<String, String> inputParameters = new HashMap<>();

        for (int k = 0; k < parameterNodes.getLength(); k++) {
            Node extensionElementsChild = parameterNodes.item(k);
            String f = ProcessingChildXML.xmlSplitByColon(extensionElementsChild.getNodeName());
            if ("connector".equals(f)) {
                NodeList inputOutputChildNodes = extensionElementsChild.getChildNodes();

                for (int l = 0; l < inputOutputChildNodes.getLength(); l++) {
                    Node inputOutputChild = inputOutputChildNodes.item(l);
                    String a = ProcessingChildXML.xmlSplitByColon(inputOutputChild.getNodeName());

                    if ("inputOutput".equals(a)) {
                        NodeList inputParameterNodes = inputOutputChild.getChildNodes();

                        for (int m = 0; m < inputParameterNodes.getLength(); m++) {
                            Node inputParameterNode = inputParameterNodes.item(m);
                            String paramType = ProcessingChildXML.xmlSplitByColon(inputParameterNode.getNodeName());

                            if ("inputParameter".equals(paramType)) {
                                String parameterName = inputParameterNode.getAttributes()
                                        .getNamedItem("name")
                                        .getNodeValue();

                                // Check for nested structures like camunda:map or direct values
                                NodeList childNodes = inputParameterNode.getChildNodes();
                                if (childNodes.getLength() > 0) {
                                    String parameterValue = inputParameterNode.getTextContent().trim();
                                    inputParameters.put(parameterName, parameterValue);
                                }
                            }
                        }
                    }
                }
            }
        }
        return inputParameters;
    }



}
