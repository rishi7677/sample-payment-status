package com.example.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class PaymentStatusServiceApplication {

	/** Boots the Spring application and embedded local dependencies. */
	public static void main(String[] args) {
		SpringApplication.run(PaymentStatusServiceApplication.class, args);
	}
}
