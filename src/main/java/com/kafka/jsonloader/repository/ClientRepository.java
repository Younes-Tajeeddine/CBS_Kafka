package com.kafka.jsonloader.repository;
import org.springframework.data.jpa.repository.JpaRepository;

import com.kafka.jsonloader.entity.*;

public interface ClientRepository extends JpaRepository<Client,Long> {

}
 