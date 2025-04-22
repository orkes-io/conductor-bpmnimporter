package io.orkes.conductor.enumerator;

public enum CamundaKeys {
    FORMKEY("camunda:formKey"),TYPE("camunda:type"),TOPIC("camunda:topic"), CLASS("camunda:class"),INITIATOR("camunda:initiator");

    private final String key;

    CamundaKeys( String key) {
        this.key = key;
    }

    public String getKey(){
        return key;
    }
}
