package com.kafka.jsonloader.entity;

import java.util.Date;
import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.Id;
import javax.persistence.Table;
import javax.persistence.Temporal;
import javax.persistence.TemporalType;

@Entity
@Table(name = "CLIENT")
public class Client {

    @Id
    @Column(name = "ID_CLIENT")
    private Long id_client;

    @Column(name = "NOM")
    private String nom;

    @Column(name = "PRENOM")
    private String prenom;

    @Column(name = "ADRESSE")
    private String adresse;

    @Column(name = "N_TELEPHONE")
    private String n_telephone;

    @Column(name = "SOLDE")
    private Double solde;

    @Column(name = "DATE_NAISSANCE")
    @Temporal(TemporalType.DATE)
    private Date date_naissance;

    // Colonnes gérées par trigger : en lecture seule
    @Column(name = "CODE_CLIENT", insertable = false, updatable = false)
    private Long code_client;

    @Column(name = "DATE_CREATION", insertable = false, updatable = false)
    @Temporal(TemporalType.TIMESTAMP)
    private Date date_creation;

    @Column(name = "DATE_MODIFICATION", insertable = false, updatable = false)
    @Temporal(TemporalType.TIMESTAMP)
    private Date date_modification;

    @Column(name = "UTILISATEUR_CREER", insertable = false, updatable = false)
    private String utilisateur_creer;

    @Column(name = "UTILISATEUR_MODIFIE", insertable = false, updatable = false)
    private String utilisateur_modifie;

    // Getters et Setters

    public Long getId_client() {
        return id_client;
    }

    public void setId_client(Long id_client) {
        this.id_client = id_client;
    }

    public String getNom() {
        return nom;
    }

    public void setNom(String nom) {
        this.nom = nom;
    }

    public String getPrenom() {
        return prenom;
    }

    public void setPrenom(String prenom) {
        this.prenom = prenom;
    }

    public String getAdresse() {
        return adresse;
    }

    public void setAdresse(String adresse) {
        this.adresse = adresse;
    }

    public String getN_telephone() {
        return n_telephone;
    }

    public void setN_telephone(String n_telephone) {
        this.n_telephone = n_telephone;
    }

    public Double getSolde() {
        return solde;
    }

    public void setSolde(Double solde) {
        this.solde = solde;
    }

    public Date getDate_naissance() {
        return date_naissance;
    }

    public void setDate_naissance(Date date_naissance) {
        this.date_naissance = date_naissance;
    }

    // Getters en lecture seule pour les champs trigger

    public Long getCode_client() {
        return code_client;
    }

    public Date getDate_creation() {
        return date_creation;
    }

    public Date getDate_modification() {
        return date_modification;
    }

    public String getUtilisateur_creer() {
        return utilisateur_creer;
    }

    public String getUtilisateur_modifie() {
        return utilisateur_modifie;
    }
}
