package io.orkes.conductor.exceptionhandle.exception;

public class MultipleStartEventException extends RuntimeException{
    public MultipleStartEventException(String m){
        super(m);
    }
}
