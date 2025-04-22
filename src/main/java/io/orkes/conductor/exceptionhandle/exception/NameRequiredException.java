package io.orkes.conductor.exceptionhandle.exception;

public class NameRequiredException extends RuntimeException{
    public NameRequiredException(String m){
        super(m);
    }
}
