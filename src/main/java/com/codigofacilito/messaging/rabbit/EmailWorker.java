package com.codigofacilito.messaging.rabbit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Cola de trabajo: si hay varios trabajadores, cada tarea la toma UNO solo (competing consumers).
 */
@Component
public class EmailWorker {

    private static final Logger log = LoggerFactory.getLogger(EmailWorker.class);
    private final JsonMapper json;

    public EmailWorker(JsonMapper json) {
        this.json = json;
    }

    @RabbitListener(queues = RabbitTopology.QUEUE)
    public void send(String payload) {
        EmailTask task = json.readValue(payload, EmailTask.class);
        if ("poison".equalsIgnoreCase(task.item())) {
            // Con retry habilitado: 3 intentos y luego se rechaza → dead letter queue
            throw new IllegalStateException("No se puede enviar el correo de " + task.orderId());
        }
        log.info("[email-worker] correo enviado a {} por {}", task.customer(), task.item());
    }
}
