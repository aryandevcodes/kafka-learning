package com.learn.aryandevcodes.producer;

import com.learn.aryandevcodes.events.PaymentCompletedEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.concurrent.CompletableFuture;

import static org.mockito.Mockito.*;

class PaymentEventProducerTest {

    private KafkaTemplate<String, PaymentCompletedEvent> kafkaTemplate;
    private PaymentEventProducer producer;

    @BeforeEach
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);
        producer = new PaymentEventProducer(kafkaTemplate);
        ReflectionTestUtils.setField(producer, "paymentCompletedTopic", "payment-completed");
    }

    @Test
    void publishUsesUserIdAsKafkaKey() {
        PaymentCompletedEvent event = new PaymentCompletedEvent(
                "event-1",
                "txn-1",
                42L,
                1001L,
                2001L,
                new BigDecimal("125.00"),
                LocalDateTime.parse("2026-12-19T10:15:30")
        );

        when(kafkaTemplate.send("payment-completed", "42", event))
                .thenReturn(new CompletableFuture<>());

        producer.publish(event);

        verify(kafkaTemplate, times(1))
                .send("payment-completed", "42", event);
        verifyNoMoreInteractions(kafkaTemplate);
    }
}
