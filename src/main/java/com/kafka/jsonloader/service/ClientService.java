package com.kafka.jsonloader.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.jsonloader.entity.Client;
import com.kafka.jsonloader.kaf.ClientProducer;
import com.kafka.jsonloader.repository.ClientRepository;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.io.File;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Service
@Transactional
public class ClientService {

    private static final Logger logger = LoggerFactory.getLogger(ClientService.class);

    @Autowired
    private ClientRepository clientRepository;

    @Autowired
    private ClientProducer clientProducer;

    @Autowired
    private ObjectMapper objectMapper;
    
    public List<Client> saveAll(List<Client> clients) {
        return clientRepository.saveAll(clients);
    }

    public Client saveClient(Client client) {
        return clientRepository.save(client);
    }

    public List<Client> find() {
        return clientRepository.findAll();
    }

    public Optional<Client> findById(Long id) {
        return clientRepository.findById(id);
    }

    public void deleteById(Long id) {
        clientRepository.deleteById(id);
    }

    public void processClientJsonFile(String filePath) {
        try {
            File file = new File(filePath);
            Client[] clients = objectMapper.readValue(file, Client[].class);

            for (Client client : clients) {
                Optional<Client> existingOpt = clientRepository.findById(client.getId_client());

                if (existingOpt.isPresent()) {
                    Client existing = existingOpt.get();
                    if (isModified(existing, client)) {
                        logger.info("Client modifié : {}, envoi à Kafka", client.getId_client());
                        clientProducer.sendClient(client);
                    } else {
                        logger.info("Client identique : {}, ignoré", client.getId_client());
                    }
                } else {
                    logger.info("Nouveau client : {}, envoi à Kafka", client.getId_client());
                    clientProducer.sendClient(client);
                }
            }

            logger.info("Traitement du fichier JSON terminé, clients envoyés à Kafka si nécessaire.");
        } catch (Exception e) {
            logger.error("Erreur lors du traitement du fichier JSON", e);
        }
    }

    private boolean isModified(Client oldClient, Client newClient) {
        return !Objects.equals(oldClient.getNom(), newClient.getNom()) ||
               !Objects.equals(oldClient.getPrenom(), newClient.getPrenom()) ||
               !Objects.equals(oldClient.getAdresse(), newClient.getAdresse()) ||
               !Objects.equals(oldClient.getN_telephone(), newClient.getN_telephone()) ||
               !Objects.equals(oldClient.getSolde(), newClient.getSolde()) ||
               !Objects.equals(oldClient.getDate_naissance(), newClient.getDate_naissance());
    }
}