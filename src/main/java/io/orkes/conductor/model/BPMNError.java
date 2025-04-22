package io.orkes.conductor.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

@Data
@AllArgsConstructor
@NoArgsConstructor
@ToString
public class BPMNError {
    private String id;
    private String name;
    private String errorCode;
}
