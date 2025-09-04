package com.example;

import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
public class MessageControllerTest {

    @Container
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.3.3"));

    @DynamicPropertySource
    static void setProperties(DynamicPropertyRegistry registry) {
        registry.add("KAFKA_BOOTSTRAP_SERVERS", kafka::getBootstrapServers);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private KafkaConsumer kafkaConsumer;

    @BeforeEach
    void setUp() {
        RestAssured.port = port;
        kafkaConsumer.resetLatch();
    }

    @Test
    void sendMessage() throws InterruptedException {
        // Given
        Message message = new Message("Hello, Kafka!");

        // When
        RestAssured.given()
                .contentType(ContentType.JSON)
                .body(message)
                .when()
                .post("/messages")
                .then()
                .statusCode(200);

        // Then
        boolean messageReceived = kafkaConsumer.getLatch().await(10, TimeUnit.SECONDS);
        assertThat(messageReceived).isTrue();
        assertThat(kafkaConsumer.getPayload()).isEqualTo(message);
    }
}
