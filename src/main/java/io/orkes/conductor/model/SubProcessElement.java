package io.orkes.conductor.model;

import lombok.Data;

import java.util.List;
import java.util.Set;

@Data
public class SubProcessElement {
    private Set<String> duplicates;
    private List<String> errorCases;
}
