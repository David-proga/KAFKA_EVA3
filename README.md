# Sistema Distribuido de Evaluación de Créditos con Apache Kafka & AWS

Arquitectura orientada a eventos desplegada en **Amazon Web Services (EC2 + RDS PostgreSQL)** que procesa solicitudes de crédito mediante productores y consumidores de **Apache Kafka**, tolerancia a fallos con **RabbitMQ DLQ**, autenticación **JWT** y monitoreo en tiempo real con **Kafka UI** embebido en **React + Nginx**.

## Arquitectura y Componentes

| Componente | Tecnología | Función en el Flujo |
| :--- | :--- | :--- |
| **Event Streaming** | Apache Kafka (`prestamos-eventos`, `prestamos-alertas`) | Publicación y consumo asíncrono de aprobaciones, rechazos y alertas del sistema. |
| **Resiliencia / DLQ** | RabbitMQ (`loans.queue`, `loans.dlq`) | Enrutamiento por segmento y captura de mensajes fallidos en Dead Letter Queue. |
| **Backend & Seguridad** | Java / Spring Boot + JWT | API REST protegida con tokens IDaaS, productores/consumidores `@KafkaListener` y `@RabbitListener`. |
| **Base de Datos** | PostgreSQL en AWS RDS | Persistencia transaccional del estado final (`APROBADO` / `RECHAZADO`) de cada solicitud. |
| **Frontend & Proxy** | React (Vite) + Nginx | Portal Personas, Intranet Ejecutivos (JWT), proxy inverso `/api/` y visor embebido `/kafka-ui/`. |
