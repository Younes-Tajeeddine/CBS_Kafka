package com.kafka.jsonloader.kaf;

import com.kafka.jsonloader.entity.Client;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;


@Service

public class ClientProducer {

    private static final Logger logger = LoggerFactory.getLogger(ClientProducer.class);

    @Value("clients-topic") 
    private String topic;

    private final KafkaTemplate<String, Client> kafkaTemplate;

    @Autowired
    public ClientProducer(KafkaTemplate<String, Client> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendClient(Client client) {
        String key = client.getId_client().toString();
        kafkaTemplate.send(topic, key, client)
            .addCallback(
                result -> logger.info("✅ Client envoyé [partition={}, offset={}] : {}", 
                    result != null ? result.getRecordMetadata().partition() : "?", 
                    result != null ? result.getRecordMetadata().offset() : "?", 
                    client),
                ex -> logger.error("❌ Erreur d'envoi du client {} : {}", client, ex.getMessage())
            );
    }
}