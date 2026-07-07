package com.ankitkatyal.payments.producer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

@Service
public class PaymentProducer {

    private static final Logger log = LoggerFactory.getLogger(PaymentProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String rawPaymentsTopic;
    private final Resource sampleMessageResource;

    private String cachedTemplate;

    public PaymentProducer(KafkaTemplate<String, String> kafkaTemplate,
                            @Value("${payments.topics.raw-payments}") String rawPaymentsTopic,
                            @Value("classpath:sample-pacs008.xml") Resource sampleMessageResource) {
        this.kafkaTemplate = kafkaTemplate;
        this.rawPaymentsTopic = rawPaymentsTopic;
        this.sampleMessageResource = sampleMessageResource;
    }

    /**
     * Reads the sample pacs.008 XML off the classpath, swaps in a fresh MsgId/EndToEndId/TxId
     * so each publish looks like a distinct payment, and sends it to raw-payments.
     */
    public void publishSamplePayment() {
        String xml = loadTemplate();
        String messageId = "MSG-" + UUID.randomUUID();
        String txId = "TXN-" + UUID.randomUUID();

        String payload = xml
                .replaceFirst("<MsgId>.*?</MsgId>", "<MsgId>" + messageId + "</MsgId>")
                .replaceFirst("<EndToEndId>.*?</EndToEndId>", "<EndToEndId>" + txId + "</EndToEndId>")
                .replaceFirst("<TxId>.*?</TxId>", "<TxId>" + txId + "</TxId>");

        kafkaTemplate.send(rawPaymentsTopic, messageId, payload)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish payment {} to {}", messageId, rawPaymentsTopic, ex);
                    } else {
                        log.info("Published payment {} to {} (partition={}, offset={})",
                                messageId,
                                rawPaymentsTopic,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }

    private String loadTemplate() {
        if (cachedTemplate == null) {
            try (InputStream in = sampleMessageResource.getInputStream()) {
                cachedTemplate = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new IllegalStateException("Could not load sample-pacs008.xml from classpath", e);
            }
        }
        return cachedTemplate;
    }
}
