package io.github.sullis.nifi.playground;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.nifi.kafka.processors.ConsumeKafka;
import org.apache.nifi.kafka.processors.PublishKafka;
import org.apache.nifi.json.JsonRecordSetWriter;
import org.apache.nifi.json.JsonTreeReader;
import org.apache.nifi.kafka.service.Kafka3ConnectionService;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Publishes FlowFiles to a Kafka topic with {@link PublishKafka} and reads them back
 * with {@link ConsumeKafka}, against a real Kafka broker started by Testcontainers.
 */
class KafkaFlowTest {

    private static final String CONNECTION_SERVICE_ID = "kafka-connection";
    private static final int MAX_CONSUME_ATTEMPTS = 30;

    private static KafkaContainer kafka;

    @BeforeAll
    static void startKafka() {
        kafka = new KafkaContainer("apache/kafka:4.0.0")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
        kafka.start();
    }

    @AfterAll
    static void stopKafka() {
        if (kafka != null) {
            kafka.stop();
        }
    }

    @Test
    void publishThenConsume() throws Exception {
        final String topic = "topic-" + UUID.randomUUID();
        createTopic(topic);
        final List<String> messages = List.of("hello", "nifi", "kafka");

        publish(topic, messages);
        final List<MockFlowFile> consumed = consume(topic, messages.size());

        assertThat(consumed)
                .extracting(ff -> new String(ff.toByteArray(), StandardCharsets.UTF_8))
                .containsExactlyInAnyOrderElementsOf(messages);
        assertThat(consumed).allSatisfy(ff -> assertThat(ff.getAttribute("kafka.topic")).isEqualTo(topic));
    }

    @Test
    void publishRecordsThenConsume() throws Exception {
        final String topic = "records-" + UUID.randomUUID();
        createTopic(topic);

        final TestRunner publisher = TestRunners.newTestRunner(PublishKafka.class);
        addConnectionService(publisher);
        final JsonTreeReader reader = new JsonTreeReader();
        publisher.addControllerService("json-reader", reader);
        publisher.enableControllerService(reader);
        final JsonRecordSetWriter writer = new JsonRecordSetWriter();
        publisher.addControllerService("json-writer", writer);
        publisher.enableControllerService(writer);

        publisher.setProperty(PublishKafka.CONNECTION_SERVICE, CONNECTION_SERVICE_ID);
        publisher.setProperty(PublishKafka.TOPIC_NAME, topic);
        publisher.setProperty(PublishKafka.PUBLISH_STRATEGY, "USE_VALUE");
        publisher.setProperty("Record Reader", "json-reader");
        publisher.setProperty("Record Writer", "json-writer");

        final String json = "[{\"id\":1,\"name\":\"alice\"},{\"id\":2,\"name\":\"bob\"},{\"id\":3,\"name\":\"carol\"}]";
        publisher.enqueue(json.getBytes(StandardCharsets.UTF_8));
        publisher.run();
        publisher.assertAllFlowFilesTransferred(PublishKafka.REL_SUCCESS, 1);

        // one Kafka message per record
        final List<MockFlowFile> consumed = consume(topic, 3);
        assertThat(consumed)
                .hasSize(3)
                .extracting(ff -> new String(ff.toByteArray(), StandardCharsets.UTF_8))
                .allSatisfy(v -> assertThat(v).contains("\"id\"").contains("\"name\""))
                .anySatisfy(v -> assertThat(v).contains("alice"))
                .anySatisfy(v -> assertThat(v).contains("bob"))
                .anySatisfy(v -> assertThat(v).contains("carol"));
    }

    @Test
    void consumeRecords() throws Exception {
        final String topic = "consume-records-" + UUID.randomUUID();
        createTopic(topic);
        publish(topic, List.of(
                "{\"id\":1,\"name\":\"alice\"}",
                "{\"id\":2,\"name\":\"bob\"}",
                "{\"id\":3,\"name\":\"carol\"}"));

        final TestRunner consumer = newConsumer(topic);
        final JsonTreeReader reader = new JsonTreeReader();
        consumer.addControllerService("json-reader", reader);
        consumer.enableControllerService(reader);
        final JsonRecordSetWriter writer = new JsonRecordSetWriter();
        consumer.addControllerService("json-writer", writer);
        consumer.enableControllerService(writer);
        consumer.setProperty("Processing Strategy", "RECORD");
        consumer.setProperty("Record Reader", "json-reader");
        consumer.setProperty("Record Writer", "json-writer");

        final List<MockFlowFile> results = new ArrayList<>();
        int recordCount = 0;
        for (int i = 0; i < MAX_CONSUME_ATTEMPTS && recordCount < 3; i++) {
            consumer.run(1, false, i == 0);
            final List<MockFlowFile> batch = consumer.getFlowFilesForRelationship(ConsumeKafka.SUCCESS);
            results.addAll(batch);
            recordCount += batch.stream().mapToInt(ff -> Integer.parseInt(ff.getAttribute("record.count"))).sum();
            consumer.clearTransferState();
        }
        consumer.run(1, true, false);

        assertThat(recordCount).isEqualTo(3);
        assertThat(results)
                .extracting(ff -> new String(ff.toByteArray(), StandardCharsets.UTF_8))
                .allSatisfy(v -> assertThat(v).startsWith("["))
                .anySatisfy(v -> assertThat(v).contains("alice"))
                .anySatisfy(v -> assertThat(v).contains("bob"))
                .anySatisfy(v -> assertThat(v).contains("carol"));
        assertThat(results).allSatisfy(ff -> assertThat(ff.getAttribute("kafka.topic")).isEqualTo(topic));
    }

    @Test
    void consumeFromEmptyTopicProducesNoFlowFiles() throws Exception {
        final String topic = "empty-" + UUID.randomUUID();
        createTopic(topic);

        final TestRunner consumer = newConsumer(topic);
        consumer.run(2, false);
        consumer.run(1, true, false);

        consumer.assertAllFlowFilesTransferred(ConsumeKafka.SUCCESS, 0);
    }

    private void publish(final String topic, final List<String> messages) throws InitializationException {
        final TestRunner publisher = TestRunners.newTestRunner(PublishKafka.class);
        addConnectionService(publisher);
        publisher.setProperty(PublishKafka.CONNECTION_SERVICE, CONNECTION_SERVICE_ID);
        publisher.setProperty(PublishKafka.TOPIC_NAME, topic);

        messages.forEach(m -> publisher.enqueue(m.getBytes(StandardCharsets.UTF_8)));
        publisher.run(messages.size());

        publisher.assertAllFlowFilesTransferred(PublishKafka.REL_SUCCESS, messages.size());
    }

    private List<MockFlowFile> consume(final String topic, final int expected) throws InitializationException {
        final TestRunner consumer = newConsumer(topic);
        final List<MockFlowFile> results = new ArrayList<>();
        for (int i = 0; i < MAX_CONSUME_ATTEMPTS && results.size() < expected; i++) {
            consumer.run(1, false, i == 0);
            results.addAll(consumer.getFlowFilesForRelationship(ConsumeKafka.SUCCESS));
            consumer.clearTransferState();
        }
        consumer.run(1, true, false);
        return results;
    }

    private TestRunner newConsumer(final String topic) throws InitializationException {
        final TestRunner consumer = TestRunners.newTestRunner(ConsumeKafka.class);
        addConnectionService(consumer);
        consumer.setProperty("Kafka Connection Service", CONNECTION_SERVICE_ID);
        consumer.setProperty("Group ID", "group-" + UUID.randomUUID());
        consumer.setProperty("Topics", topic);
        consumer.setProperty("auto.offset.reset", "earliest");
        return consumer;
    }

    private static void addConnectionService(final TestRunner runner) throws InitializationException {
        final Kafka3ConnectionService service = new Kafka3ConnectionService();
        runner.addControllerService(CONNECTION_SERVICE_ID, service);
        runner.setProperty(service, "bootstrap.servers", kafka.getBootstrapServers());
        runner.setProperty(service, "security.protocol", "PLAINTEXT");
        runner.enableControllerService(service);
    }

    private static void createTopic(final String topic) throws Exception {
        try (AdminClient admin = AdminClient.create(
                java.util.Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                    .all().get(Duration.ofSeconds(30).toSeconds(), java.util.concurrent.TimeUnit.SECONDS);
        }
    }
}
