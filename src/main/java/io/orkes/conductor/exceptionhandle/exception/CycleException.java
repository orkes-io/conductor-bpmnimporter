package io.orkes.conductor.exceptionhandle.exception;

public class CycleException  extends RuntimeException{
    public CycleException(String m){
        super(m);
    }
}
