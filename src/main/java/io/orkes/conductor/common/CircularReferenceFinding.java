package io.orkes.conductor.common;

import io.orkes.conductor.model.BPMNElement;

import java.util.HashSet;
import java.util.Set;

public class CircularReferenceFinding {
    public static boolean hasCircularReference(BPMNElement source, BPMNElement target) {
        Set<BPMNElement> visited = new HashSet<>();
        return hasPathToTarget(target, source, visited);
    }

    /**
     * Recursively checks if there is a path from the current element to the target.
     */
    public static boolean hasPathToTarget(BPMNElement current, BPMNElement target, Set<BPMNElement> visited) {
        if (current == null || visited.contains(current)) {
            return false;
        }
        if (current.equals(target)) {
            return true;
        }
        visited.add(current);
        for (BPMNElement outgoing : current.getOutgoingElements()) { // Assuming getOutgoingElements() exists
            if (hasPathToTarget(outgoing, target, visited)) {
                return true;
            }
        }
        return false;
    }
}