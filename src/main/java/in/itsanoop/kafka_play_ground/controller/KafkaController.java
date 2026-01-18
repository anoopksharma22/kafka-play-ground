package in.itsanoop.kafka_play_ground.controller;

import in.itsanoop.kafka_play_ground.dto.Message;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.ObjectMapper;

import java.util.Properties;
import java.util.concurrent.Future;

@RestController
@RequestMapping("/kafka")
@RequiredArgsConstructor
public class KafkaController {

    private final ObjectMapper mapper;

    @PostMapping("/send")
    public Object sendMessage(@RequestBody Message message) {
        Properties properties = this.kafkaProperties();

        String topic = message.getTopic();

        // create kafka producer and publish message to topic
        try (KafkaProducer<String, Object> producer =
                     new org.apache.kafka.clients.producer.KafkaProducer<>(properties)) {

            String key = message.getKey();
            String value = mapper.writeValueAsString(message.getValue());

            ProducerRecord<String, Object> record =
                    new org.apache.kafka.clients.producer.ProducerRecord<>(topic, key, value);

            Future<RecordMetadata> response = producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    System.err.println("Failed to send message: " + exception.getMessage());
                } else {
                    System.out.println("Message sent to topic=" + metadata.topic() +
                            " partition=" + metadata.partition() + " offset=" + metadata.offset());
                }
            });
            // flush to increase chance the message is sent before method returns
            producer.flush();
        } catch (Exception e) {
            System.err.println("Producer error: " + e.getMessage());
        }
        return "Message sent to topic: " + topic;
    }

    public Properties kafkaProperties() {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:19092,localhost:19093,localhost:19094");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        return props;
    }
}
