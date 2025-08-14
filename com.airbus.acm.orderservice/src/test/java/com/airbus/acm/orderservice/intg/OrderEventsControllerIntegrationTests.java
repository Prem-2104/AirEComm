package com.airbus.acm.orderservice.intg;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.TestPropertySource;

import com.airbus.acm.orderservice.dto.OrderDTO;
import com.airbus.acm.orderservice.model.Order;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(topics = "Order-Events")
@TestPropertySource(properties = { "spring.kafka.producer.bootstrap-servers=${spring.embedded.kafka.brokers}",
		"spring.kafka.admin.properties.bootstrap.servers=${spring.embedded.kafka.brokers}" })
@Slf4j
public class OrderEventsControllerIntegrationTests {

//	this both are done;

	// configure the embeded kafka brokers instead of our own seriver running
	// brokers.
	// override kafka producer bootstrap address to the embeded kafka brokers one.

	// configure kafka consumer int the test.
	// wire kafka consumer and embeded kafka brokers.
	// consume from embeded kafka brokers and assert it.

	@Autowired
	TestRestTemplate restTemplate;

	@Autowired
	EmbeddedKafkaBroker embeddedKafkaBroker;

	private org.apache.kafka.clients.consumer.Consumer<Integer, String> consumer;

	@Autowired
	ObjectMapper objectMapper;

	@LocalServerPort
	private int port;

	@BeforeEach
	void setup() {
		var configs = new HashMap<>(KafkaTestUtils.consumerProps("group1", "true", embeddedKafkaBroker));
		configs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

		consumer = new DefaultKafkaConsumerFactory(configs, new IntegerDeserializer(), new StringDeserializer())
				.createConsumer();
		embeddedKafkaBroker.consumeFromAllEmbeddedTopics(consumer);
	}

	@AfterEach
	void tearDown() {
		consumer.close();
	}

	@Test
	void postOrderEvent() {
		var url = "http://localhost:" + port + "/Orders/v1/save";

		var httpHeaders = new HttpHeaders();
		httpHeaders.set("content-type", MediaType.APPLICATION_JSON_VALUE.toString());

		OrderDTO orderDto = TestUtil.newOrderDto();
		var httpEntity = new HttpEntity<>(orderDto, httpHeaders);

		ResponseEntity<String> responseEntity = restTemplate.exchange(url, HttpMethod.POST, httpEntity, String.class);

		assertEquals(responseEntity.getStatusCode(), HttpStatus.CREATED);
		assertEquals("Order Placed Successfully", responseEntity.getBody());

		ConsumerRecords<Integer, String> consumerRecords = KafkaTestUtils.getRecords(consumer);

		assertEquals(1, consumerRecords.count());
		consumerRecords.forEach((consumerRecord) -> {

			try {

				log.info("Record value received by sconsumer :: " + consumerRecord.value());
				Order order = objectMapper.readValue(consumerRecord.value(), Order.class);
				assertEquals(orderDto.getOrderId(), order.getOrderId());

				log.info("Records received from consumer :: " + order + "  id:: " + order.getOrderId());
			} catch (JsonProcessingException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}

		});
	}
}
