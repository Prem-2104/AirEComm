package com.airbus.acm.prodectservice.config;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.FixedBackOff;

import com.airbus.acm.prodectservice.order.service.FailureRecordServiceImpl;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

@Configuration
@EnableKafka
@Slf4j
//@EnableKafkaRetryTopic
public class KafkaProductServiceConsumerConfig {

	@Autowired
	KafkaProperties properties;

	@Autowired
	ObjectMapper objectMapper;

	@Value("${spring.kafka.template.default-topic}")
	private String topic;

	@Autowired
	KafkaTemplate<Integer, String> kafkaTemplate;

	@Autowired
	FailureRecordServiceImpl failureService;

//	@Bean
//	RetryTopicConfiguration retryTopicConfiguration(RetryTopicConfigurationBuilder builder) {
//		return builder.maxAttempts(3).fixedBackOff(3000) // 2 seconds delay between retries
//				.retryTopicSuffix(".RETRY").dltSuffix(".DLT").create(kafkaTemplate);
//	}

	DeadLetterPublishingRecoverer publishingRecoverer() {

		return new DeadLetterPublishingRecoverer(kafkaTemplate, (r, e) -> {
			if (e.getCause() instanceof RecoverableDataAccessException) {
				log.info(" deadletter publishing Recover caused by :: RecoverableDataAccessException ----");
				return new TopicPartition(topic + ".RETRY", r.partition());
			} else {
				log.info(
						" deadletter publishing Recover caused by :: Different Exceptions ---- Consumer record value :: "
								+ r.value());
				return new TopicPartition(topic + ".DLT", r.partition());
			}
		});
	}

	ConsumerRecordRecoverer consumerRecordRecoverer2 = (consumerRecord1, excetion) -> {

		var consumerRecord = (ConsumerRecord<Integer, String>) consumerRecord1;
		String message = (String) consumerRecord.value();

		if (excetion.getCause() instanceof RecoverableDataAccessException) {

			failureService.save(consumerRecord, excetion, "RETRY");
			log.info("Retry Record is saved into Table ");
		} else {

			failureService.save(consumerRecord, excetion, "DEAD");
			log.info("DEAD Record is saved into Table ");
		}
	};

	public DefaultErrorHandler errorHandler() {

		var backOff = new FixedBackOff(1000, 3);

		var exponentialBackOff = new ExponentialBackOffWithMaxRetries(2);

		// multipier of retry seconds interverl
		exponentialBackOff.setInitialInterval(1_000L);
		exponentialBackOff.setMultiplier(2);
		exponentialBackOff.setMaxInterval(2_000L);

		DefaultErrorHandler defaultErrorHandler = new DefaultErrorHandler(
				/* publishingRecoverer() */ consumerRecordRecoverer2, /* backOff */ exponentialBackOff);

//		var notRetryExceptions = List.of(IllegalArgumentException.class);
//		notRetryExceptions.forEach(defaultErrorHandler::addNotRetryableExceptions);
//
//		var retryExceptionsList = List.of(RecoverableDataAccessException.class);
//		retryExceptionsList.forEach(defaultErrorHandler::addRetryableExceptions);

		defaultErrorHandler.addNotRetryableExceptions(IllegalArgumentException.class);
		defaultErrorHandler.addRetryableExceptions(RecoverableDataAccessException.class);

		defaultErrorHandler.setRetryListeners((consRecord, ex, attempt) -> {
			// here you can investigae message on which it failed. details of message on
			// retry, just to debug.
			log.info("REtry LIstner received record {} :: and delivery attempt {} , exception :: {}", consRecord,
					attempt, ex.getLocalizedMessage());
		});

		return defaultErrorHandler;
	}

	@Bean
	ConcurrentKafkaListenerContainerFactory<?, ?> kafkaListenerContainerFactory(
			ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
			ObjectProvider<ConsumerFactory<Object, Object>> kafkaConsumerFactory,
			ObjectProvider<ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>> kafkaContainerCustomizer) {
		ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
		configurer.configure(factory, kafkaConsumerFactory
				.getIfAvailable(() -> new DefaultKafkaConsumerFactory<>(this.properties.buildConsumerProperties())));

		factory.setConcurrency(3);
//		configurer.configure(factory, null);

		factory.setCommonErrorHandler(errorHandler());

		factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);

		kafkaContainerCustomizer.ifAvailable(factory::setContainerCustomizer);
		return factory;
	}

}
