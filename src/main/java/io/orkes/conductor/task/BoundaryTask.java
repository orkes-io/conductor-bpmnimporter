package io.orkes.conductor.task;

import io.orkes.conductor.handler.TaskHandler;
import io.orkes.conductor.handler.TaskHandlerFactory;
import io.orkes.conductor.model.BPMNElement;
import org.json.JSONArray;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class BoundaryTask {
    static Logger logger = LoggerFactory.getLogger(BoundaryTask.class);

    public static JSONObject createTimerInterruptingEvent(String id, String name, String duration) {
        return new JSONObject()
                .put("name", name)                          // Sets the "name" field
                .put("taskReferenceName", id)      // Sets the "taskReferenceName" field
                .put("type", "WAIT")                        // Sets the "type" field
                .put("inputParameters", new JSONObject()   // Creates a nested "inputParameters" object
                        .put("duration", duration + " seconds"));
    }


    public static JSONArray generateTimerCase(List<Map<String, String>> attachedToRef) {
        JSONArray defaultTasksArray = new JSONArray(); // Array to hold multiple default tasks
        for (Map<String, String> taskDetails : attachedToRef) {
            String taskName = taskDetails.get("Taskname");
            if (taskName.isEmpty()) {
                taskName = "defaultTaskName";
            }
            String taskType = taskDetails.get("type");
            String taskReferenceName = taskDetails.get("id");

            // Obtain the appropriate task handler based on the task type
            TaskHandler taskHandler = TaskHandlerFactory.getTaskHandler(taskType);

            if (taskHandler != null) {
                Map<String, Object> defaultTaskData = new HashMap<>();
                defaultTaskData.put("TaskName", taskName);

                // Use the task handler to create the task JSON
                JSONObject taskJson = taskHandler.createTask(taskReferenceName, defaultTaskData);
                defaultTasksArray.put(taskJson); // Add to the array
            } else {
                logger.error("No TaskHandler found for task type: " + taskType);
            }
        }
        return defaultTasksArray;
    }

    public static JSONArray generateOutgoingCase(List<BPMNElement> outgoingElements) {
        JSONArray tasksArray = new JSONArray();
        for (BPMNElement element : outgoingElements) {
            JSONObject taskJson = new JSONObject();
            String taskName = element.getName();
            if (taskName.isEmpty()) {
                taskName = "defaultTaskName";
            }
            String taskType = element.getType();
            String taskReferenceName = element.getId();
            TaskHandler taskHandler = TaskHandlerFactory.getTaskHandler(taskType);
            if (taskHandler != null) {
                Map<String, Object> defaultTaskData = new HashMap<>();
                defaultTaskData.put("TaskName", taskName);
                JSONObject taskJson1 = taskHandler.createTask(taskReferenceName, defaultTaskData);
                tasksArray.put(taskJson1); // Add to the array
            } else {
                logger.error("No TaskHandler found for task type: " + taskType);
            }
        }

        return tasksArray;
    }


    public static JSONObject generateForkWithTasks(JSONObject forkBase, JSONArray forkTimerTasks, JSONArray interruptTasks) {
        // Get the forkTasks array from the base structure
        JSONArray forkTasksArray = forkBase.getJSONArray("forkTasks");

        // Add the provided arrays as separate forks
        forkTasksArray.put(forkTimerTasks);
        forkTasksArray.put(interruptTasks);

        // Return the updated fork JSON
        return forkBase;
    }

    public static JSONObject createSignalBoundaryEvent(String id, String name, String eventName) {
        return new JSONObject()
                .put("name", name + "_" + eventName)
                .put("taskReferenceName", id + "_ref")
                .put("type", "WAIT")
                .put("inputParameters", new JSONObject());
    }

    public static JSONObject createTimerBoundaryNonInterruptingEvent(String id, String name, String originalTimeStr, String timeZone, String timerType) {

        if (timerType.equals("timeDate")) {
            ZonedDateTime originalTime = null;
            originalTime = ZonedDateTime.parse(originalTimeStr);
            ZoneId currentZone = ZoneId.systemDefault();
            ZonedDateTime convertedTime = originalTime.withZoneSameInstant(currentZone);

            // Convert to desired format
            DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm 'GMT'XXX");
            String newTimeStr = convertedTime.format(formatter);
            // Parse the timeZone (e.g., "05:30") to extract hours and minutes
            String[] timeZoneParts = timeZone.split(":");
            int hoursOffset = Integer.parseInt(timeZoneParts[0]);
            int minutesOffset = Integer.parseInt(timeZoneParts[1]);

            // Create a Duration object with the parsed time zone values
            Duration offsetDuration = Duration.ofHours(hoursOffset).plusMinutes(minutesOffset);

            // Subtract the time zone offset from the original time (convertedTime)
            ZonedDateTime updatedTime = convertedTime.minus(offsetDuration);

            // Format the updated time to the desired format
            String updatedTimeStr = updatedTime.format(formatter);

            return new JSONObject()
                    .put("name", name)
                    .put("taskReferenceName", id + "_ref")
                    .put("type", "WAIT")
                    .put("inputParameters", new JSONObject().put("until", updatedTimeStr));
        } else if (timerType.equals("timeDuration")) {
            return new JSONObject()
                    .put("name", name)
                    .put("taskReferenceName", id + "_ref")
                    .put("type", "WAIT")
                    .put("inputParameters", new JSONObject().put("duration", originalTimeStr));
        } else {
            return new JSONObject();
        }
    }
}