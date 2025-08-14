package com.airbus.acm.orderservice.kafka;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import com.airbus.acm.orderservice.event.OrderEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class OrderEventProducer {

	@Value("${spring.kafka.template.default-topic}")
	String topic;

	@Autowired
	KafkaTemplate<Integer, String> kafkaTemplate;

	@Autowired
	ObjectMapper mapper;

	// Non blocking and asynchonize call
	public CompletableFuture<SendResult<Integer, String>> sendMessage(OrderEvent orderEvent)
			throws JsonProcessingException {

		// as of now not supported header, its look like payload new way.
		List<Header> headers = List.of(new RecordHeader("event-source", "scanner".getBytes()));

		log.info("Order to be sent to Producer :: orderEvent.getOrder():: " + orderEvent.getOrder());
		ProducerRecord<Integer, String> producerRecord = new ProducerRecord<>(topic, orderEvent.getEventId(),
				mapper.writeValueAsString(orderEvent.getOrder()));

		log.info("Message prepared as Producer record to be sent to Kafka template, brokers");

		var result = kafkaTemplate.send(producerRecord);

//		var result = kafkaTemplate.send(topic, orderEvent.getEventId(),
//		mapper.writeValueAsString(orderEvent.getOrder()));

		return result.whenComplete((result2, exception) -> {

			if (exception == null) {
				log.info("Message sent from producer sucessfully at partition:: "
						+ result2.getProducerRecord().partition());
			} else {
				log.info("Message Not Delivered to Consumer.");
			}
		});
	}

	// blocking and timeout
	public SendResult<Integer, String> sendMessage_Approach2(OrderEvent orderEvent)
			throws JsonProcessingException, InterruptedException, ExecutionException, TimeoutException {

		log.info("Message prepared as Producer record to be sent to Kafka template, brokers");

		var result = kafkaTemplate
				.send(topic, orderEvent.getEventId(), mapper.writeValueAsString(orderEvent.getOrder()))
				.get(3, TimeUnit.SECONDS);

		log.info("Message sent from producer sucessfully at partition:: ");

		return result;
	}
}
