package com.example.order_processor_dlq;

import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface LoanRepository extends JpaRepository<LoanRequest, Long> {
    List<LoanRequest> findByStatus(String status);
}