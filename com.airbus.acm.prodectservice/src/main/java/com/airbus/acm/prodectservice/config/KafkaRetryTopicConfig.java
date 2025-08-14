//package com.airbus.acm.prodectservice.config;
//
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.context.annotation.Bean;
//import org.springframework.context.annotation.Configuration;
//import org.springframework.kafka.annotation.EnableKafkaRetryTopic;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
//import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;
//
//@Configuration
//@EnableKafkaRetryTopic
//public class KafkaRetryTopicConfig {
//
//	@Autowired
//	KafkaTemplate<Integer, String> kafkaTemplate;
//
//	@Bean
//	RetryTopicConfiguration retryTopicConfiguration(RetryTopicConfigurationBuilder builder) {
//		return builder.maxAttempts(3).fixedBackOff(3000) // 2 seconds
//				.retryTopicSuffix(".RETRY").dltSuffix(".DLT").create(kafkaTemplate); // create("order-events");
//	}
//}