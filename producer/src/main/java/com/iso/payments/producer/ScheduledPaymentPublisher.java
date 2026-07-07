package com.iso.payments.producer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Emits a simulated payment onto payments.pacs008.raw every 5 seconds, standing in for
 * a real bank's outbound payment feed.
 */
@Component
public class ScheduledPaymentPublisher {

    private static final Logger log = LoggerFactory.getLogger(ScheduledPaymentPublisher.class);

    private final PaymentProducer paymentProducer;

    public ScheduledPaymentPublisher(PaymentProducer paymentProducer) {
        this.paymentProducer = paymentProducer;
    }

    @Scheduled(fixedRateString = "${payments.producer.emit-interval-ms:5000}")
    public void emitScheduledPayment() {
        log.debug("Scheduled tick - publishing a new sample payment");
        paymentProducer.publishSamplePayment();
    }
}
