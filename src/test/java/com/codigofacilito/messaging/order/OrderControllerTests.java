package com.codigofacilito.messaging.order;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.given;

/** Slice web (módulo 9): solo el controlador; los brokers no se tocan. */
@WebMvcTest(OrderController.class)
class OrderControllerTests {

    @Autowired MockMvcTester mvc;
    @MockitoBean OrderService service;

    @Test
    void aceptaUnPedidoValido() {
        given(service.create(new CreateOrderRequest("ana", "café", 2))).willReturn("abc-123");

        var result = mvc.post().uri("/api/orders").contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {"customer":"ana","item":"café","quantity":2}
                        """).exchange();

        assertThat(result).hasStatus(HttpStatus.ACCEPTED)
                .bodyJson().extractingPath("$.orderId").isEqualTo("abc-123");
    }

    @Test
    void rechazaUnPedidoInvalido() {
        var result = mvc.post().uri("/api/orders").contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {"customer":"","item":"café","quantity":0}
                        """).exchange();

        assertThat(result).hasStatus(HttpStatus.BAD_REQUEST);
    }
}
