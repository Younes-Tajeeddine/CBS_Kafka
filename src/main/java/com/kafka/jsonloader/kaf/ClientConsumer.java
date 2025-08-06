package com.kafka.jsonloader.kaf;

import com.kafka.jsonloader.entity.Client;
import com.kafka.jsonloader.repository.ClientRepository;

import java.util.Objects;
import java.util.Optional;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ClientConsumer {

    private static final Logger logger = LoggerFactory.getLogger(ClientConsumer.class);
    private static final String DLT_TOPIC = "clients-topic.DLT";

    @Autowired
    private ClientRepository clientRepository;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "clients-topic", groupId = "oracle-consumer-group")
    @Transactional
    public void consume(ConsumerRecord<String, Client> record, 
                       @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                       @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
                       @Header(KafkaHeaders.OFFSET) long offset) {
        
        try {
            Client client = record.value();
            String key = record.key();
            
            logger.info("📥 Message reçu - Partition: {}, Offset: {}, Key: {}", partition, offset, key);
            
            // Validation du message
            if (!validateClient(client)) {
                logger.warn("⚠️ Message invalide détecté - Partition: {}, Offset: {}", partition, offset);
                sendToDLT(record, "Message invalide - validation échouée");
                return;
            }
            
            // Traitement du client
            processClient(client, partition, offset);
            
        } catch (Exception e) {
            logger.error("❌ Erreur lors du traitement du message - Partition: {}, Offset: {}", partition, offset, e);
            sendToDLT(record, "Erreur de traitement: " + e.getMessage());
        }
    }

    private boolean validateClient(Client client) {
        if (client == null) {
            logger.warn("❌ Client est null");
            return false;
        }
        
        if (client.getId_client() == null) {
            logger.warn("❌ id_client est manquant");
            return false;
        }
        
        if (client.getNom() == null || client.getNom().trim().isEmpty()) {
            logger.warn("❌ nom est manquant ou vide");
            return false;
        }
        
        if (client.getPrenom() == null || client.getPrenom().trim().isEmpty()) {
            logger.warn("❌ prenom est manquant ou vide");
            return false;
        }
        
        if (client.getSolde() == null) {
            logger.warn("❌ solde est manquant");
            return false;
        }
        
        // Vérification que solde est un nombre valide
        try {
            Double.parseDouble(client.getSolde().toString());
        } catch (NumberFormatException e) {
            logger.warn("❌ solde n'est pas un nombre valide: {}", client.getSolde());
            return false;
        }
        
        return true;
    }

    private void processClient(Client client, int partition, long offset) {
        Optional<Client> existingClient = clientRepository.findById(client.getId_client());
        
        if (existingClient.isPresent()) {
            Client existing = existingClient.get();
            
            // Vérifier si des modifications ont été apportées
            if (hasChanges(existing, client)) {
                // Mise à jour des champs
                existing.setNom(client.getNom());
                existing.setPrenom(client.getPrenom());
                existing.setDate_naissance(client.getDate_naissance());
                existing.setAdresse(client.getAdresse());
                existing.setN_telephone(client.getN_telephone());
                existing.setSolde(client.getSolde());
                
                clientRepository.save(existing);
                logger.info("🔄 Client mis à jour - ID: {}, Partition: {}, Offset: {}", 
                    client.getId_client(), partition, offset);
            } else {
                logger.info("ℹ️ Client inchangé - ID: {}, Partition: {}, Offset: {}", 
                    client.getId_client(), partition, offset);
            }
        } else {
            // Nouveau client
            clientRepository.save(client);
            logger.info("✅ Client inséré - ID: {}, Partition: {}, Offset: {}", 
                client.getId_client(), partition, offset);
        }
    }

    private boolean hasChanges(Client existing, Client newClient) {
        return !Objects.equals(existing.getNom(), newClient.getNom()) ||
               !Objects.equals(existing.getPrenom(), newClient.getPrenom()) ||
               !Objects.equals(existing.getDate_naissance(), newClient.getDate_naissance()) ||
               !Objects.equals(existing.getAdresse(), newClient.getAdresse()) ||
               !Objects.equals(existing.getN_telephone(), newClient.getN_telephone()) ||
               !Objects.equals(existing.getSolde(), newClient.getSolde());
    }

    private void sendToDLT(ConsumerRecord<String, Client> record, String errorMessage) {
        try {
            DLTMessage dltMessage = new DLTMessage();
            dltMessage.setOriginalMessage(record.value());
            dltMessage.setErrorMessage(errorMessage);
            dltMessage.setTopic(record.topic());
            dltMessage.setPartition(record.partition());
            dltMessage.setOffset(record.offset());
            dltMessage.setTimestamp(System.currentTimeMillis());
            
            kafkaTemplate.send(DLT_TOPIC, record.key(), dltMessage);
            logger.info("📤 Message envoyé au DLT - Partition: {}, Offset: {}, Erreur: {}", 
                record.partition(), record.offset(), errorMessage);
        } catch (Exception e) {
            logger.error("❌ Erreur lors de l'envoi au DLT", e);
        }
    }

    // Classe interne pour structurer les messages DLT
    public static class DLTMessage {
        private Client originalMessage;
        private String errorMessage;
        private String topic;
        private int partition;
        private long offset;
        private long timestamp;

        // Getters et Setters
        public Client getOriginalMessage() { return originalMessage; }
        public void setOriginalMessage(Client originalMessage) { this.originalMessage = originalMessage; }
        
        public String getErrorMessage() { return errorMessage; }
        public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
        
        public String getTopic() { return topic; }
        public void setTopic(String topic) { this.topic = topic; }
        
        public int getPartition() { return partition; }
        public void setPartition(int partition) { this.partition = partition; }
        
        public long getOffset() { return offset; }
        public void setOffset(long offset) { this.offset = offset; }
        
        public long getTimestamp() { return timestamp; }
        public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
    }
}