package com.codigofacilito.messaging.rabbit;

/**
 * Tarea para un trabajador: "envía este correo".
 */
public record EmailTask(String orderId, String customer, String item) {
}
