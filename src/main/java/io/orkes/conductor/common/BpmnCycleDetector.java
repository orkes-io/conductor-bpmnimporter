package io.orkes.conductor.common;

import org.camunda.bpm.model.bpmn.Bpmn;
import org.camunda.bpm.model.bpmn.BpmnModelInstance;
import org.camunda.bpm.model.bpmn.instance.SequenceFlow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class BpmnCycleDetector {
    static Logger logger = LoggerFactory.getLogger(BpmnCycleDetector.class);
    private final Map<String, List<String>> graph = new HashMap<>();
    private final Set<String> visited = new HashSet<>();
    private final Set<String> stack = new HashSet<>(); // Used for cycle detection

    public void addEdge(String from, String to) {
        graph.computeIfAbsent(from, k -> new ArrayList<>()).add(to);
    }

    // Detect cycles using Depth-First Search (DFS)
    private boolean hasCycle(String node) {
        if (stack.contains(node)) return true; // Cycle detected
        if (visited.contains(node)) return false;

        visited.add(node);
        stack.add(node);

        for (String neighbor : graph.getOrDefault(node, new ArrayList<>())) {
            if (hasCycle(neighbor)) return true;
        }

        stack.remove(node);
        return false;
    }

  public boolean detectCycle() {
    for (String node : graph.keySet()) {
      visited.clear();
      stack.clear();
      if (hasCycle(node)) {
        logger.error("Error: Cycle connection detected at node {}", node);
        return true;
      }
    }
    return false;
  }

    public static boolean detectCycleInBpmn(String files) {

        BpmnModelInstance modelInstance = null;
        try {
            modelInstance =
                    Bpmn.readModelFromStream(
                            new ByteArrayInputStream(files.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            return false;
        }

        BpmnCycleDetector detector = new BpmnCycleDetector();

        Collection<SequenceFlow> flows = modelInstance.getModelElementsByType(SequenceFlow.class);

        // Extract nodes and build graph
        for (SequenceFlow flow : flows) {
            String sourceId = flow.getSource().getId();
            String targetId = flow.getTarget().getId();
            detector.addEdge(sourceId, targetId);
        }

        return detector.detectCycle();
    }
}
