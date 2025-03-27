package io.orkes.conductor.exceptionhandle;

import java.util.Arrays;
import java.util.HashSet;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.multipart.MaxUploadSizeExceededException;

import io.orkes.conductor.exceptionhandle.exception.*;

@ControllerAdvice
public class GlobalExceptionHandler {

  // Handle custom EmptyFileException
  @ExceptionHandler(EmptyFileException.class)
  public ResponseEntity<?> handleEmptyFileException(EmptyFileException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1001", "file is empty", new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(InvalidTypeException.class)
  public ResponseEntity<?> handleInvalidTypeException(InvalidTypeException ex) {
    ErrorMessage errorMessage =
        new ErrorMessage("1002", "Invalid file type. Please upload a .bpmn file.", new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(Exception.class)
  public ResponseEntity<?> handleGenericException(Exception ex) {
    ErrorMessage errorMessage = new ErrorMessage("1007", "Invalid Bpmn file", new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(NameExistsException.class)
  public ResponseEntity<?> handleNameExistsException(NameExistsException ex) {
    ErrorMessage errorMessage =
        new ErrorMessage("1014", "Workflow with the same name exists", new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(NameRequiredException.class)
  public ResponseEntity<?> handleNameRequiredException(NameRequiredException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1005", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(WorkFlowException.class)
  public ResponseEntity<?> handleWorkFlowException(WorkFlowException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1015", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(UnsupportedTaskException.class)
  public ResponseEntity<?> handleUnsupportedTaskException(UnsupportedTaskException ex) {
    String[] tasks = ex.getMessage().split(",");
    ErrorMessage errorMessage =
        new ErrorMessage(
            "1004", ex.getMessage() + " not supported", new HashSet<>(Arrays.asList(tasks)));
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(UnlinkedTasksException.class)
  public ResponseEntity<?> handleUnlinkedTasksException(UnlinkedTasksException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1011", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(UnlinkedStartEventException.class)
  public ResponseEntity<?> handleUnlinkedStartEventException(UnlinkedStartEventException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1012", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(MultipleJoiningTaskException.class)
  public ResponseEntity<?> handleMultipleJoiningTaskException(MultipleJoiningTaskException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1013", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  // Handle file size limit exceptions
  @ExceptionHandler(MaxUploadSizeExceededException.class)
  public ResponseEntity<String> handleMaxUploadSizeException(MaxUploadSizeExceededException ex) {
    return new ResponseEntity<>("File size exceeds the limit!", HttpStatus.PAYLOAD_TOO_LARGE);
  }

  @ExceptionHandler(CommonException.class)
  public ResponseEntity<?> handleCommonException(CommonException ex) {
    ErrorMessage errorMessage =
        new ErrorMessage("1008", "Condition branch name is required for gateways", new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(TimerException.class)
  public ResponseEntity<?> handleTimerException(TimerException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1009", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(MultipleStartEventException.class)
  public ResponseEntity<?> handleMultipleStartException(MultipleStartEventException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1010", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(SequentialLaneNotSupportedException.class)
  public ResponseEntity<?> sequentialLaneNotSupportedException(
      SequentialLaneNotSupportedException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1016", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(IncompleteBpmnException.class)
  public ResponseEntity<?> incompleteBpmnException(IncompleteBpmnException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1017", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(CycleException.class)
  public ResponseEntity<?> cycleException(CycleException ex) {
    ErrorMessage errorMessage =
        new ErrorMessage("1018", "BPMN file contains a circular reference", new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(RefNameRequiredException.class)
  public ResponseEntity<?> handleRefNameRequiredException(RefNameRequiredException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1019", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(EmptyBPMNFileException.class)
  public ResponseEntity<?> handleEmptyBPMNFileException(EmptyBPMNFileException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1020", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }

  @ExceptionHandler(UnsupportedEventBasedTaskException.class)
  public ResponseEntity<?> handleUnsupportedEventBasedTaskException(
      UnsupportedEventBasedTaskException ex) {
    ErrorMessage errorMessage = new ErrorMessage("1021", ex.getMessage(), new HashSet<>());
    return new ResponseEntity<>(errorMessage, HttpStatus.BAD_REQUEST);
  }
}
