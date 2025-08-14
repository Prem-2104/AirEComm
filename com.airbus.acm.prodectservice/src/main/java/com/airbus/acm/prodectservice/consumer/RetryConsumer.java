package com.airbus.acm.prodectservice.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class RetryConsumer {

//	@RetryableTopic
	@KafkaListener(topics = "Order-Events.RETRY", groupId = "Retry-Order-Event-Group")
	public void listen(ConsumerRecord<Integer, String> cosnumerRecord,
			@Header(KafkaHeaders.RECEIVED_TOPIC) String receivedTopic) {
		cosnumerRecord.headers().forEach(header -> {

			log.info(" Header Value :: key {}  and value {}", header.key(), new String(header.value()));
		});

		log.info("Message {} received in topic {} ", cosnumerRecord, receivedTopic);
	}

	@KafkaListener(topics = "Order-Events.DLT", groupId = "DLT-Order-Event-Group")
	public void dltHandler(Object message, ConsumerRecord<Integer, String> cosnumerRecord,
			@Header(KafkaHeaders.RECEIVED_TOPIC) String receivedTopic) {
		log.info("Message class type :: {} , consrecord {} received in dlt handler at topic {} ", message.getClass(),
				cosnumerRecord.value(), receivedTopic);
	}

}
