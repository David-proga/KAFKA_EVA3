package com.example.order_processor_dlq.kafka.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import java.time.LocalDateTime;

public class LoanKafkaEvent {

    @NotBlank(message = "El ID del préstamo es obligatorio")
    private String loanId;

    @NotBlank(message = "El nombre del cliente es obligatorio")
    private String clientName;

    @NotNull(message = "El monto es obligatorio")
    @Positive(message = "El monto debe ser mayor a cero")
    private Double amount;

    @NotBlank(message = "El estado es obligatorio")
    private String status;

    private String eventType;
    private LocalDateTime timestamp;

    public LoanKafkaEvent() {
        this.timestamp = LocalDateTime.now();
    }

    public LoanKafkaEvent(String loanId, String clientName, Double amount, String status, String eventType) {
        this.loanId = loanId;
        this.clientName = clientName;
        this.amount = amount;
        this.status = status;
        this.eventType = eventType;
        this.timestamp = LocalDateTime.now();
    }

    public String getLoanId() { return loanId; }
    public void setLoanId(String loanId) { this.loanId = loanId; }

    public String getClientName() { return clientName; }
    public void setClientName(String clientName) { this.clientName = clientName; }

    public Double getAmount() { return amount; }
    public void setAmount(Double amount) { this.amount = amount; }

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }

    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }

    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
}