package io.orkes.conductor.exceptionhandle.exception;


public class RefNameRequiredException extends RuntimeException{
    public RefNameRequiredException(String m){
        super(m);
    }
}