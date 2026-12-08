package com.codigofacilito.messaging.rabbit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Lee los correos que no se pudieron enviar (dead letter queue "emails.dead").
 * Al consumirlos se confirman (ack) y salen de la cola.
 */
@Component
public class EmailDeadLetterListener {

    private static final Logger log = LoggerFactory.getLogger(EmailDeadLetterListener.class);

    @RabbitListener(queues = RabbitTopology.DEAD_QUEUE)
    public void deadLetters(String payload) {
        log.warn("[emails.dead] correo enviado a revisión manual: {}", payload);
    }
}
