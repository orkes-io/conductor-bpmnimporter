package io.orkes.conductor.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.json.JSONArray;

import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class GatewaysDTO {
    private int id;
    private JSONArray jsonArray;
    private String lastRef;
    private String lastGatewayId;
    private BPMNElement lastGatewayElement;
    private List<String> errorCases;
}
