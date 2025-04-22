package io.orkes.conductor.exceptionhandle.exception;

public class SequentialLaneNotSupportedException extends RuntimeException{
    public SequentialLaneNotSupportedException(String m){
        super(m);
    }
}
