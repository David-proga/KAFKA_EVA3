package com.example.order_processor_dlq;

import jakarta.persistence.*;

@Entity
public class LoanRequest {
    
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    private String rut;
    private String fullName;
    private String clientType;
    private String nationality;
    private Double income;
    private Double amount;
    private Integer installments;
    private String status; // PENDIENTE, APROBADO, RECHAZADO

    // Getters y Setters
    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getRut() { return rut; }
    public void setRut(String rut) { this.rut = rut; }
    public String getFullName() { return fullName; }
    public void setFullName(String fullName) { this.fullName = fullName; }
    public String getClientType() { return clientType; }
    public void setClientType(String clientType) { this.clientType = clientType; }
    public String getNationality() { return nationality; }
    public void setNationality(String nationality) { this.nationality = nationality; }
    public Double getIncome() { return income; }
    public void setIncome(Double income) { this.income = income; }
    public Double getAmount() { return amount; }
    public void setAmount(Double amount) { this.amount = amount; }
    public Integer getInstallments() { return installments; }
    public void setInstallments(Integer installments) { this.installments = installments; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
}