package com.airbus.acm.prodectservice.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;

import lombok.extern.slf4j.Slf4j;

//@Component
@Slf4j
public class ProductServiceKafkaConsumer {

	@KafkaListener(topics = "Order-Events" /* ,containerFactory = ConcurrentKafkaListenerContainerFactory.class */)
	public void handMessage(ConsumerRecord<Integer, String> record) {

		// used other class, refere them.
		log.info("received record :: " + record);
	}

}
