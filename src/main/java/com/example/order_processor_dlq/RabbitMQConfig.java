package com.example.order_processor_dlq;

import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    public static final String LOANS_EXCHANGE = "loans.exchange";
    public static final String LOANS_QUEUE = "loans.queue";
    public static final String LOANS_ROUTING_KEY = "loan.created";

    public static final String DLX_EXCHANGE = "loans.dlx";
    public static final String DLQ_QUEUE = "loans.dlq";
    public static final String DLX_ROUTING_KEY = "loan.dead";

    // NUEVAS RAMAS (COLAS)
    public static final String PYMES_QUEUE = "pymes.queue";
    public static final String PERSONAS_QUEUE = "personas.queue";
    public static final String PYMES_ROUTING_KEY = "loan.pyme";
    public static final String PERSONAS_ROUTING_KEY = "loan.persona";

    @Bean public DirectExchange loansExchange() { return new DirectExchange(LOANS_EXCHANGE, true, false); }
    @Bean public DirectExchange dlxExchange() { return new DirectExchange(DLX_EXCHANGE, true, false); }

    @Bean public Queue loansQueue() {
        return QueueBuilder.durable(LOANS_QUEUE)
                .withArgument("x-dead-letter-exchange", DLX_EXCHANGE)
                .withArgument("x-dead-letter-routing-key", DLX_ROUTING_KEY).build();
    }
    @Bean public Queue dlqQueue() { return new Queue(DLQ_QUEUE, true); }
    
    // Declarar nuevas colas en AWS
    @Bean public Queue pymesQueue() { return new Queue(PYMES_QUEUE, true); }
    @Bean public Queue personasQueue() { return new Queue(PERSONAS_QUEUE, true); }

    // Enlazar las colas al Exchange principal
    @Bean public Binding loansBinding() { return BindingBuilder.bind(loansQueue()).to(loansExchange()).with(LOANS_ROUTING_KEY); }
    @Bean public Binding dlqBinding() { return BindingBuilder.bind(dlqQueue()).to(dlxExchange()).with(DLX_ROUTING_KEY); }
    @Bean public Binding pymesBinding() { return BindingBuilder.bind(pymesQueue()).to(loansExchange()).with(PYMES_ROUTING_KEY); }
    @Bean public Binding personasBinding() { return BindingBuilder.bind(personasQueue()).to(loansExchange()).with(PERSONAS_ROUTING_KEY); }
}