package io.orkes.conductor.exceptionhandle.exception;

public class IncompleteBpmnException extends RuntimeException{
    public IncompleteBpmnException(String m){
        super(m);
    }
}
