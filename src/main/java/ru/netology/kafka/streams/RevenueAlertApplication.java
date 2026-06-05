package ru.netology.kafka.streams;

import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;

public class RevenueAlertApplication {
    private static final String DEFAULT_CONFIG = "application.properties";

    public static void main(String[] args) throws IOException {
        String configPath = args.length > 0 ? args[0] : DEFAULT_CONFIG;
        Properties properties = loadProperties(configPath);
        Topology topology = buildTopology(properties);

        KafkaStreams streams = new KafkaStreams(topology, streamProperties(properties));
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }

    static Topology buildTopology(Properties properties) {
        StreamsBuilder builder = new StreamsBuilder();

        String purchasesTopic = properties.getProperty("purchases.topic", "purchases");
        String productsTopic = properties.getProperty("products.topic", "products");
        String alertsTopic = properties.getProperty("alerts.topic", "product-alerts");
        double threshold = Double.parseDouble(properties.getProperty("alert.threshold", "3000.0"));
        Duration windowSize = Duration.ofSeconds(Long.parseLong(properties.getProperty("window.size.seconds", "60")));
        Duration grace = Duration.ofSeconds(Long.parseLong(properties.getProperty("window.grace.seconds", "5")));

        Serde<GenericRecord> avroSerde = genericAvroSerde(properties);

        KTable<Long, GenericRecord> products = builder
                .stream(productsTopic, Consumed.with(Serdes.ByteArray(), avroSerde))
                .selectKey((key, product) -> longField(product, "id"))
                .toTable(Materialized.with(Serdes.Long(), avroSerde));

        KStream<Long, PurchaseRevenue> purchaseRevenue = builder
                .stream(purchasesTopic, Consumed.with(Serdes.ByteArray(), avroSerde))
                .selectKey((key, purchase) -> longField(purchase, "productid"))
                .join(products, RevenueAlertApplication::toRevenue)
                .filter((productId, revenue) -> revenue != null);

        purchaseRevenue
                .groupByKey(Grouped.with(Serdes.Long(), PurchaseRevenue.serde()))
                .windowedBy(TimeWindows.ofSizeAndGrace(windowSize, grace))
                .aggregate(
                        RevenueSummary::empty,
                        (productId, revenue, summary) -> summary.add(productId, revenue.productName(), revenue.amount()),
                        Materialized.with(Serdes.Long(), RevenueSummary.serde())
                )
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream()
                .filter((windowedProductId, summary) -> summary.totalRevenue() > threshold)
                .map((windowedProductId, summary) -> KeyValue.pair(
                        alertKey(windowedProductId),
                        AlertMessage.from(windowedProductId, summary, threshold)
                ))
                .to(alertsTopic, Produced.with(Serdes.String(), Serdes.String()));

        return builder.build();
    }

    private static Properties streamProperties(Properties properties) {
        Properties result = new Properties();
        result.putAll(properties);
        result.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.LongSerde.class);
        result.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, GenericAvroSerde.class);
        result.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);
        return result;
    }

    private static Serde<GenericRecord> genericAvroSerde(Properties properties) {
        GenericAvroSerde serde = new GenericAvroSerde();
        serde.configure(Map.of("schema.registry.url", properties.getProperty("schema.registry.url")), false);
        return serde;
    }

    private static PurchaseRevenue toRevenue(GenericRecord purchase, GenericRecord product) {
        if (purchase == null || product == null) {
            return null;
        }
        long quantity = longField(purchase, "quantity");
        double price = doubleField(product, "price");
        String productName = stringField(product, "name");
        return new PurchaseRevenue(productName, quantity * price);
    }

    private static long longField(GenericRecord record, String fieldName) {
        Object value = record.get(fieldName);
        if (value instanceof Number number) {
            return number.longValue();
        }
        throw new IllegalArgumentException("Field " + fieldName + " is not a number: " + value);
    }

    private static double doubleField(GenericRecord record, String fieldName) {
        Object value = record.get(fieldName);
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        throw new IllegalArgumentException("Field " + fieldName + " is not a number: " + value);
    }

    private static String stringField(GenericRecord record, String fieldName) {
        Object value = record.get(fieldName);
        return value == null ? "" : value.toString();
    }

    private static String alertKey(Windowed<Long> windowedProductId) {
        return windowedProductId.key() + "@" + Instant.ofEpochMilli(windowedProductId.window().start());
    }

    private static Properties loadProperties(String configPath) throws IOException {
        Properties properties = new Properties();
        Path path = Path.of(configPath);
        if (Files.isRegularFile(path)) {
            try (InputStream input = Files.newInputStream(path)) {
                properties.load(input);
            }
            return properties;
        }

        try (InputStream input = RevenueAlertApplication.class.getClassLoader().getResourceAsStream(configPath)) {
            if (input == null) {
                throw new IOException("Config file not found: " + configPath);
            }
            properties.load(input);
        }
        return properties;
    }

    public record PurchaseRevenue(String productName, double amount) {
        static Serde<PurchaseRevenue> serde() {
            return JsonSerde.of(PurchaseRevenue.class);
        }
    }

    public record RevenueSummary(long productId, String productName, double totalRevenue) {
        static RevenueSummary empty() {
            return new RevenueSummary(-1L, "", 0.0);
        }

        RevenueSummary add(long productId, String productName, double amount) {
            return new RevenueSummary(productId, productName, totalRevenue + amount);
        }

        static Serde<RevenueSummary> serde() {
            return JsonSerde.of(RevenueSummary.class);
        }
    }

    public record AlertMessage(long productId, String productName, double totalRevenue, double threshold, String windowStart, String windowEnd) {
        static String from(Windowed<Long> windowedProductId, RevenueSummary summary, double threshold) {
            AlertMessage alert = new AlertMessage(
                    windowedProductId.key(),
                    summary.productName(),
                    summary.totalRevenue(),
                    threshold,
                    Instant.ofEpochMilli(windowedProductId.window().start()).toString(),
                    Instant.ofEpochMilli(windowedProductId.window().end()).toString()
            );
            return JsonSerde.toJson(alert);
        }
    }
}
