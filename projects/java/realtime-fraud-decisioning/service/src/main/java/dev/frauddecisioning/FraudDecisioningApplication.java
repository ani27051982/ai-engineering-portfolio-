package dev.frauddecisioning;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class FraudDecisioningApplication {

    public static void main(String[] args) {
        SpringApplication.run(FraudDecisioningApplication.class, args);
    }
}
