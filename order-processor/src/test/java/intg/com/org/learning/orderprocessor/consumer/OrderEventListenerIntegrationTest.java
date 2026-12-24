package com.org.learning.orderprocessor.consumer;

import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** The listener's only effect is its log, so that is what these tests read. */
@SpringBootTest
@ActiveProfiles("local")
@ExtendWith(OutputCaptureExtension.class)
@EmbeddedKafka(topics = "orders-db.public.orders", partitions = 1)
@TestPropertySource(properties =
        "spring.kafka.consumer.bootstrap-servers=${spring.embedded.kafka.brokers}")
class OrderEventListenerIntegrationTest {

    private static final String ORDER_1 = """
            {
              "id": 1,
              "customer_id": "customer-1",
              "product": "laptop",
              "quantity": 2,
              "price": "1299.99",
              "status": "NEW",
              "created_at": "2026-07-11T10:15:30.123456Z",
              "updated_at": "2026-07-11T10:15:30.123456Z"
            }""";

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Value("${app.kafka.topics.orders}")
    private String ordersTopic;

    @Test
    void createDeleteAndTombstone_areAllHandled(CapturedOutput output) throws Exception {
        send("""
                {"before": null, "after": %s, "op": "c", "ts_ms": 1783937730456}
                """.formatted(ORDER_1));
        send("""
                {"before": %s, "after": null, "op": "d", "ts_ms": 1783937730789}
                """.formatted(ORDER_1));
        send(null);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(output)
                .contains("Order created: OrderSnapshot[id=1, customerId=customer-1")
                .contains("Order deleted: OrderSnapshot[id=1, customerId=customer-1")
                .contains("Tombstone received, key={\"id\":1}"));
        assertThat(output).doesNotContain("Skipping record");
    }

    @Test
    void unreadableRecord_isSkippedAndTheNextOneIsHandled(CapturedOutput output) throws Exception {
        send("not json");
        send("""
                {"before": null, "after": %s, "op": "r", "ts_ms": 1783937730456}
                """.formatted(ORDER_1));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(output)
                .contains("Skipping record after retries")
                .contains("Order snapshot: OrderSnapshot[id=1"));
    }

    private void send(String value) throws Exception {
        var producerFactory = new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(embeddedKafkaBroker), new StringSerializer(), new StringSerializer());
        try {
            new KafkaTemplate<>(producerFactory).send(ordersTopic, "{\"id\":1}", value).get();
        } finally {
            producerFactory.destroy();
        }
    }
}
