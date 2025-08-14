package com.airbus.acm.orderservice.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaAutoCreateConfig {

	@Value("${spring.kafka.template.default-topic}")
	public String topic;

	@Bean
	public NewTopic orderEvent() {
		return TopicBuilder.name(topic).partitions(3).replicas(3).build();
	}
}
