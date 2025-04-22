package io.orkes.conductor.model;

import lombok.Data;
import org.json.JSONArray;

import java.util.List;

@Data
public class CreateJSONElement {
    private JSONArray jsonArray;
    private List<String> errorFromCreateJSONElements;
}
