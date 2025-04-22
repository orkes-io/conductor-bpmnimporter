package io.orkes.conductor.handler;

import io.orkes.conductor.handler.tasks.BusinessTaskHandler;
import io.orkes.conductor.handler.tasks.ExclusiveGatewayHandler;
import io.orkes.conductor.handler.tasks.HumanTaskHandler;
import io.orkes.conductor.handler.tasks.InlineTaskHandler;
import io.orkes.conductor.handler.tasks.ManualTaskHandler;
import io.orkes.conductor.handler.tasks.RecieveTaskHandler;
import io.orkes.conductor.handler.tasks.SendTaskHandler;
import io.orkes.conductor.handler.tasks.ServiceTaskHandler;
import io.orkes.conductor.handler.tasks.SimpleTaskHanlder;

import java.util.HashMap;
import java.util.Map;

public class TaskHandlerFactory {
    private static final Map<String, TaskHandler> taskHandlers = new HashMap<>();

    static {
        taskHandlers.put("userTask", new HumanTaskHandler());
        taskHandlers.put("task", new SimpleTaskHanlder());
        taskHandlers.put("serviceTask", new ServiceTaskHandler());
        taskHandlers.put("scriptTask", new InlineTaskHandler());
        taskHandlers.put("businessRuleTask", new BusinessTaskHandler());
        taskHandlers.put("exclusiveGateway", new ExclusiveGatewayHandler());
        taskHandlers.put("manualTask", new ManualTaskHandler());
        taskHandlers.put("sendTask", new SendTaskHandler());
        taskHandlers.put("receiveTask", new RecieveTaskHandler());
    }

    public static TaskHandler getTaskHandler(String taskType) {
        return taskHandlers.get(taskType);
    }
}
