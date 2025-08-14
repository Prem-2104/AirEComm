package com.airbus.acm.prodectservice.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import com.airbus.acm.prodectservice.PaymentService;
import com.airbus.acm.prodectservice.order.model.Order;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class ProductServiceKafkaConsumerManualOffset implements AcknowledgingMessageListener<Integer, String> {

	@Autowired
	ObjectMapper objectMapper;

	@Autowired
	PaymentService paymentService;

	@Override
	@KafkaListener(topics = "Order-Events" /* ,containerFactory = ConcurrentKafkaListenerContainerFactory.class */)
	public void onMessage(ConsumerRecord<Integer, String> record, Acknowledgment acknowledgment) {

		try {
			Order order = objectMapper.readValue(record.value(), Order.class);

			log.info("Order Received at Kafka Consumer :: " + order.toString());
			paymentService.processOrder(record);

		} catch (JsonProcessingException e) {
			// TODO Auto-generated catch block
			e.printStackTrace();
		}

		log.info("Consumer finished on Record :: " + record);
		acknowledgment.acknowledge();

	}
}
