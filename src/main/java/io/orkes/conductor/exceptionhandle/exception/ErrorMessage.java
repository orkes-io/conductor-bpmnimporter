package io.orkes.conductor.exceptionhandle.exception;

import java.util.Set;


public record ErrorMessage(String errorCode,
                           String errorMessage, Set<String> unSupportedTasks) {
}
