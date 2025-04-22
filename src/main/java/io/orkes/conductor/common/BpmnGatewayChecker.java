package io.orkes.conductor.common;

import org.camunda.bpm.model.bpmn.Bpmn;
import org.camunda.bpm.model.bpmn.BpmnModelInstance;
import org.camunda.bpm.model.bpmn.instance.*;

import java.io.File;
import java.util.*;

public class BpmnGatewayChecker {

    public static void main(String[] args) {
        // Load the BPMN model from file
        BpmnModelInstance modelInstance = Bpmn.readModelFromFile(new File("/home/ajinthampi/Downloads/Issue101.bpmn"));

        // Find all Parallel Gateways
        Collection<ParallelGateway> parallelGateways = modelInstance.getModelElementsByType(ParallelGateway.class);

        for (ParallelGateway parallelGateway : parallelGateways) {
            System.out.println("Checking Parallel Gateway: " + parallelGateway.getId());

            // Get outgoing flows of the parallel gateway
            Collection<SequenceFlow> outgoingFlows = parallelGateway.getOutgoing();

            for (SequenceFlow flow : outgoingFlows) {
                FlowNode targetNode = flow.getTarget();

                // Check if an exclusive gateway appears after the parallel gateway
                if (targetNode instanceof ExclusiveGateway) {
                    ExclusiveGateway exclusiveGateway = (ExclusiveGateway) targetNode;
                    System.out.println("Found Exclusive Gateway: " + exclusiveGateway.getId() + " after Parallel Gateway: " + parallelGateway.getId());

                    // Check if the parallel gateway is eventually closed by an inclusive gateway
                    InclusiveGateway closingInclusiveGateway = findClosingInclusiveGateway(parallelGateway);
                    if (closingInclusiveGateway != null) {
                        System.out.println("Parallel Gateway: " + parallelGateway.getId() +
                                " is closed by Inclusive Gateway: " + closingInclusiveGateway.getId());
                        System.out.println("Pattern Matched: Parallel Gateway is closed by an Inclusive Gateway but has an Exclusive Gateway after it.");
                    }
                }
            }
        }
    }

    /**
     * Function to traverse the BPMN flow and find the Inclusive Gateway that merges a Parallel Gateway's paths
     */
    private static InclusiveGateway findClosingInclusiveGateway(ParallelGateway parallelGateway) {
        Queue<FlowNode> queue = new LinkedList<>();
        Set<String> visited = new HashSet<>();

        // Add all outgoing nodes from the parallel gateway to the queue
        for (SequenceFlow outgoing : parallelGateway.getOutgoing()) {
            queue.add(outgoing.getTarget());
        }

        while (!queue.isEmpty()) {
            FlowNode currentNode = queue.poll();
            if (visited.contains(currentNode.getId())) {
                continue;
            }
            visited.add(currentNode.getId());

            // If we find an Inclusive Gateway, return it
            if (currentNode instanceof InclusiveGateway) {
                return (InclusiveGateway) currentNode;
            }

            // Add the next nodes to the queue
            for (SequenceFlow outgoing : currentNode.getOutgoing()) {
                queue.add(outgoing.getTarget());
            }
        }
        return null; // No inclusive gateway found
    }
}
