package io.orkes.conductor.model;

import java.util.List;
import java.util.Set;

import lombok.Data;

@Data
public class SubProcessElement {
  private Set<String> duplicates;
  private List<String> errorCases;
}
