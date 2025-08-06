package com.kafka.jsonloader.kaf;

import com.kafka.jsonloader.entity.Client;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@EnableKafka
@Configuration
public class KafkaConsumerConfig {

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Bean
    public ConsumerFactory<String, Client> clientConsumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "oracle-consumer-group");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE, "com.kafka.jsonloader.entity.Client");
        
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Client> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Client> factory = 
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(clientConsumerFactory());
        
        // Configuration du gestionnaire d'erreur pour rediriger vers DLT
        DefaultErrorHandler errorHandler = new DefaultErrorHandler((record, exception) -> {
            try {
                // Créer un message DLT avec les informations de l'erreur
                DLTMessage dltMessage = new DLTMessage();
                dltMessage.setOriginalTopic(record.topic());
                dltMessage.setOriginalPartition(record.partition());
                dltMessage.setOriginalOffset(record.offset());
                dltMessage.setErrorMessage("Erreur de désérialisation: " + exception.getMessage());
                
                // Gérer le message original de manière sécurisée
                if (record.value() instanceof byte[]) {
                    dltMessage.setOriginalMessage(new String((byte[]) record.value()));
                } else if (record.value() != null) {
                    dltMessage.setOriginalMessage(record.value().toString());
                } else {
                    dltMessage.setOriginalMessage("null");
                }
                
                dltMessage.setTimestamp(System.currentTimeMillis());
                
                // Envoyer au DLT avec une clé sécurisée
                String key = record.key() != null ? record.key().toString() : "unknown";
                kafkaTemplate.send("clients-topic.DLT", key, dltMessage);
                System.out.println("📤 Message avec erreur de désérialisation envoyé au DLT: " + exception.getMessage());
            } catch (Exception e) {
                System.err.println("❌ Erreur lors de l'envoi au DLT: " + e.getMessage());
            }
        });
        
        // Désactiver les retries
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) -> {
            // Pas de retry
        });
        
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    public static class DLTMessage {
        private String originalTopic;
        private int originalPartition;
        private long originalOffset;
        private String errorMessage;
        private String originalMessage;
        private long timestamp;

        // Getters et Setters
        public String getOriginalTopic() { return originalTopic; }
        public void setOriginalTopic(String originalTopic) { this.originalTopic = originalTopic; }
        
        public int getOriginalPartition() { return originalPartition; }
        public void setOriginalPartition(int originalPartition) { this.originalPartition = originalPartition; }
        
        public long getOriginalOffset() { return originalOffset; }
        public void setOriginalOffset(long originalOffset) { this.originalOffset = originalOffset; }
        
        public String getErrorMessage() { return errorMessage; }
        public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
        
        public String getOriginalMessage() { return originalMessage; }
        public void setOriginalMessage(String originalMessage) { this.originalMessage = originalMessage; }
        
        public long getTimestamp() { return timestamp; }
        public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
    }
}