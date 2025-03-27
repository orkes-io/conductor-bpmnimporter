package io.orkes.conductor.handler;

import java.util.HashMap;
import java.util.Map;

import io.orkes.conductor.handler.tasks.*;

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
