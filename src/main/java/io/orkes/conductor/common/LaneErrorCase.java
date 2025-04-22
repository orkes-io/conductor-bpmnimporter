package io.orkes.conductor.common;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class LaneErrorCase {
    private int startEventCount;
    private int laneCount;
    private int laneSetCount;
}
