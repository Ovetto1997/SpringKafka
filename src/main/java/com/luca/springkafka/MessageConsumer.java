package com.luca.springkafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MessageConsumer {
    private static final Logger log = LoggerFactory.getLogger(MessageConsumer.class);

    @KafkaListener(topics = KafkaTopicConfig.TOPIC)
    public void listen(ConsumerRecord<String, String> record) {
        log.info("Ricevuto '{}' <- partizione {}, offset {}",
                record.value(), record.partition(), record.offset());
    }
}
