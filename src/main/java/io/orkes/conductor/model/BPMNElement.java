package io.orkes.conductor.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class BPMNElement {
    private String id;
    private String name;
    private String type; // Task, StartEvent, EndEvent, Gateway
    private Map<String, String> httpTasks = new HashMap<>();
    private List<BPMNElement> outgoingElements = new ArrayList<>();
    private Map<String, String> variables = new HashMap<>();
    private String subType;
    private List<Map<String, Object>> decisionCases = new ArrayList<>();
    private String script;
    private String condition;
    private boolean interruptingFlag;
    private List<Map<String, String>> attachedToRef;
    private List<Map<String, Object>> inputCollection = new ArrayList<>();
    private int incoming;
    private int outgoing;
    private BPMNError error;
    private boolean isWhileLoopEnd = false;
    private String timeDuration;
    private String timeType;
    private boolean isWhileLoopStart = false;
    private WeakReference<BPMNElement> targetElementDoWhile;
    private String eventName;
    private boolean gatewayDefaultFlag=false;

    private BPMNElement(Builder builder) {
        this.id = builder.id;
        this.name = builder.name;
        this.type = builder.type;
        this.httpTasks = builder.httpTasks;
        this.outgoingElements = builder.outgoingElements;
        this.variables = builder.variables;
        this.subType = builder.subType;
        this.decisionCases = builder.decisionCases;
        this.script = builder.script;
        this.condition = builder.condition;
        this.interruptingFlag = builder.interruptingFlag;
        this.attachedToRef = builder.attachedToRef;
        this.inputCollection = builder.inputCollection;
        this.incoming = builder.incoming;
        this.outgoing = builder.outgoing;
        this.error = builder.error;
        this.isWhileLoopEnd = builder.isWhileLoopEnd;
        this.timeDuration=builder.timeDuration;
        this.timeType = builder.timeType;
        this.isWhileLoopStart = builder.isWhileLoopStart;
        this.targetElementDoWhile = builder.targetElementDoWhile;
        this.eventName = builder.eventName;
        this.gatewayDefaultFlag=builder.gatewayDefaultFlag;
    }

    // Static Builder class
    public static class Builder {
        private String id;
        private String name;
        private String type;
        private Map<String, String> httpTasks = new HashMap<>();
        private List<BPMNElement> outgoingElements = new ArrayList<>();
        private Map<String, String> variables = new HashMap<>();
        private String subType;
        private List<Map<String, Object>> decisionCases = new ArrayList<>();
        private String script;
        private String condition;
        private boolean interruptingFlag;
        private List<Map<String, String>> attachedToRef;
        private List<Map<String, Object>> inputCollection = new ArrayList<>();
        private int incoming;
        private int outgoing;
        private BPMNError error;
        private boolean isWhileLoopEnd;
        private String timeDuration;
        private String timeType;
        private WeakReference<BPMNElement> targetElementDoWhile;
        private boolean isWhileLoopStart;
        private String eventName;
        private boolean gatewayDefaultFlag;

        // Mandatory fields in the Builder's constructor
        public Builder(String id, String name, String type) {
            this.id = id;
            this.name = name;
            this.type = type;
        }

        public Builder setIsWhileLoopEnd(boolean isWhileLoopEnd) {
            this.isWhileLoopEnd = isWhileLoopEnd;
            return this;
        }

        public Builder setGatewayDefaultFlag(boolean gatewayDefaultFlag) {
            this.gatewayDefaultFlag = gatewayDefaultFlag;
            return this;
        }

        // Methods to set optional fields
        public Builder httpTasks(Map<String, String> httpTasks) {
            this.httpTasks = httpTasks;
            return this;
        }

        public Builder outgoingElements(List<BPMNElement> outgoingElements) {
            this.outgoingElements = outgoingElements;
            return this;
        }

        public Builder variables(Map<String, String> variables) {
            this.variables = variables;
            return this;
        }

        public Builder subType(String subType) {
            this.subType = subType;
            return this;
        }

        public Builder decisionCases(List<Map<String, Object>> decisionCases) {
            this.decisionCases = decisionCases;
            return this;
        }

        public Builder script(String script) {
            this.script = script;
            return this;
        }

        public Builder condition(String condition) {
            this.condition = condition;
            return this;
        }
        public Builder timeDuration (String timeDuration) {
            this.timeDuration = timeDuration;
            return this;
        }
        public Builder timeType (String timeType) {
            this.timeType = timeType;
            return this;
        }
        public Builder eventName (String eventName) {
            this.eventName = eventName;
            return this;
        }

        public Builder attachedToRef(List<Map<String, String>> attachedToRef) {
            this.attachedToRef = attachedToRef;
            return this;
        }

        public Builder interruptingFlag(Boolean interruptingFlag) {
            this.interruptingFlag = interruptingFlag;
            return this;
        }

        // Build method to create an instance of BPMNElement
        public BPMNElement build() {
            return new BPMNElement(this);
        }

        public Builder inputCollection(List<Map<String, Object>> inputCollection) {
            this.inputCollection = inputCollection;
            return this;
        }

        public Builder incoming(int incoming) {
            this.incoming = incoming;
            return this;
        }

        public Builder outgoing(int outgoing) {
            this.outgoing = outgoing;
            return this;
        }

        public Builder error(BPMNError error) { // New method to set the error
            this.error = error;
            return this;
        }
        public Builder IsWhileLoopStart(boolean isWhileLoopStart) {
            this.isWhileLoopStart = isWhileLoopStart;
            return this;
        }
        public Builder targetElementDoWhile(WeakReference<BPMNElement> targetElementDoWhile) {
            this.targetElementDoWhile = targetElementDoWhile;
            return this;
        }
    }

    public void addVariable(String key, String value) {
        this.variables.put(key, value);
    }

    public void addDecisionCase(Map<String, Object> decisionCase) {
        if (decisionCase != null) {
            this.decisionCases.add(decisionCase);
        }
    }


    public void addOutgoingElement(BPMNElement element) {
        outgoingElements.add(element);
    }
}

