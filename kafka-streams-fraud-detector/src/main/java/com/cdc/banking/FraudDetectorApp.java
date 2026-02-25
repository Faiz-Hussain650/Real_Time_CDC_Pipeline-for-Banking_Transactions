package com.cdc.banking;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Properties;

public class FraudDetectorApp {

    private static final Logger log = LoggerFactory.getLogger(FraudDetectorApp.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fraud-detector-app");
        
        String bootstrapServers = System.getenv("BOOTSTRAP_SERVERS");
        if (bootstrapServers == null) {
            bootstrapServers = "localhost:29092"; 
        }
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        // 1. Consume from Debezium topic
        KStream<String, String> sourceStream = builder.stream("postgres.public.transactions", Consumed.with(Serdes.String(), Serdes.String()));

        // 2. Process and route
        Map<String, KStream<String, String>> branches = sourceStream.split(Named.as("branch-"))
                .branch((key, value) -> isMalformed(value), Branched.as("malformed"))
                .defaultBranch(Branched.as("valid"));

        KStream<String, String> malformedStream = branches.get("branch-malformed");
        KStream<String, String> validStream = branches.get("branch-valid");

        // 3. Sink Malformed to DLQ
        malformedStream.to("transactions-dlq", Produced.with(Serdes.String(), Serdes.String()));

        // 4. Score Valid transactions
        KStream<String, String> scoredStream = validStream
                .mapValues(value -> scoreTransaction(value))
                .filter((key, value) -> value != null && !value.equals("{}"));

        // 5. Sink Scored to Output Topic
        scoredStream.to("transactions-scored", Produced.with(Serdes.String(), Serdes.String()));

        Topology topology = builder.build();
        log.info("Topology: \n{}", topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, props);
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }

    private static boolean isMalformed(String jsonValue) {
        if (jsonValue == null || jsonValue.trim().isEmpty()) {
            return true;
        }
        try {
            JsonNode root = mapper.readTree(jsonValue);
            if (!root.has("op")) {
                return true;
            }
            return false;
        } catch (Exception e) {
            log.warn("Malformed JSON received: {}", jsonValue);
            return true;
        }
    }

    private static String scoreTransaction(String jsonValue) {
        try {
            JsonNode root = mapper.readTree(jsonValue);
            JsonNode after = root.get("after");
            
            if (after == null || after.isNull()) {
                return "{}"; 
            }

            ObjectNode scoredTx = mapper.createObjectNode();
            
            scoredTx.put("transaction_id", after.path("transaction_id").asText());
            scoredTx.put("card_id", after.path("card_id").asText());
            scoredTx.put("user_id", after.path("user_id").asText());
            
            double amount = after.path("amount").asDouble(0.0);
            scoredTx.put("amount", amount);
            scoredTx.put("merchant_id", after.path("merchant_id").asText());
            
            scoredTx.put("transaction_time", after.path("transaction_time").asText());
            scoredTx.put("location", after.path("location").asText());

            boolean isFraud = false;
            double fraudScore = 0.0;
            String scoringReason = "OK";

            // Simple rules for scoring
            if (amount > 10000) {
                isFraud = true;
                fraudScore = 0.95;
                scoringReason = "Amount exceeded threshold verification level ($10,000)";
            } else if (amount > 5000) {
                fraudScore = 0.50;
                scoringReason = "Unusually high amount";
            } else {
                fraudScore = 0.10;
            }

            scoredTx.put("is_fraud", isFraud ? 1 : 0);
            scoredTx.put("fraud_score", fraudScore);
            scoredTx.put("scoring_reason", scoringReason);

            return mapper.writeValueAsString(scoredTx);
        } catch (Exception e) {
            log.error("Error scoring transaction: {}", jsonValue, e);
            return "{}";
        }
    }
}
