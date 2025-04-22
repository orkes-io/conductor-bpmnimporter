package io.orkes.conductor.exceptionhandle.exception;

public class NameExistsException extends RuntimeException {
    public NameExistsException(String m){
        super(m);
    }
}
