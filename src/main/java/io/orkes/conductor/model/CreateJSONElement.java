package io.orkes.conductor.model;

import java.util.List;

import org.json.JSONArray;

import lombok.Data;

@Data
public class CreateJSONElement {
  private JSONArray jsonArray;
  private List<String> errorFromCreateJSONElements;
}
