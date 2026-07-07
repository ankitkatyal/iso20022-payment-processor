package com.ankitkatyal.payments.producer;

import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

/**
 * Fires a single payment on startup so we can prove the producer works end-to-end
 * before wiring up the recurring scheduler in Task 8.
 */
@Component
public class StartupPaymentRunner implements CommandLineRunner {

    private final PaymentProducer paymentProducer;

    public StartupPaymentRunner(PaymentProducer paymentProducer) {
        this.paymentProducer = paymentProducer;
    }

    @Override
    public void run(String... args) {
        paymentProducer.publishSamplePayment();
    }
}
