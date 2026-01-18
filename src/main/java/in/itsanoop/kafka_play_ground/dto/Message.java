package in.itsanoop.kafka_play_ground.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import tools.jackson.databind.JsonNode;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Message {
    private String topic;
    private String key;
    private JsonNode value;
}
