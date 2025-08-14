package com.airbus.acm.prodectservice.intg;

import static org.junit.jupiter.api.Assertions.assertEquals;
//import static org.hamcrest.CoreMatchers.isA;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.HashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import com.airbus.acm.prodectservice.PaymentService;
import com.airbus.acm.prodectservice.consumer.ProductServiceKafkaConsumerManualOffset;
import com.airbus.acm.prodectservice.order.service.OrderServiceImpl;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

@SpringBootTest

@EmbeddedKafka(topics = { "Order-Events", "Order-Events.RETRY", "Order-Events.DLT" })
@TestPropertySource(properties = { "spring.kafka.producer.bootstrap-servers=${spring.embedded.kafka.brokers}",
		"spring.kafka.consumer.bootstrap-servers=${spring.embedded.kafka.brokers}" })
@Slf4j
public class OrderEventConsumerIntegrationTest {

	@Autowired
	EmbeddedKafkaBroker embeddedKafkaBroker;

	@Autowired
	KafkaTemplate<Integer, String> kafkaTemplate;

	@Autowired
	KafkaListenerEndpointRegistry endpointRegistry;

	@MockitoSpyBean
	PaymentService paymentServiceSpy;

	@MockitoSpyBean
	ProductServiceKafkaConsumerManualOffset consumerSpy;

	@Autowired
	OrderServiceImpl orderServiceImpl;

	@Autowired
	ObjectMapper objectMapper;

	private org.apache.kafka.clients.consumer.Consumer<Integer, String> consumer;

	@Value("${spring.kafka.template.default-topic}")
	private String topic;

	@BeforeEach
	void setup() {
		// tell consumer container, to wait for all the partitions are assigned. so that
		// , will not have prob in reading msg.

		endpointRegistry.getListenerContainers().forEach(container -> {
			ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
		});
	}

	@Test
	void testPublishOrder() throws InterruptedException, ExecutionException, JsonProcessingException {

		// given

		String orderJson = "{\"orderEventType\" : \"CREATE\", \"timestamp\" : \"12:12:12\" ,"
				+ " \"component\" : [ { \"componentName\": \"NewTestComponnent\","
				+ "\"componentType\" :\"lowerComponent\", \"module\": \" Test MOdule\","
				+ "\"units\": \"quaunity\",\"description\":\"usage componennt\"} ] }";

		kafkaTemplate.sendDefault(orderJson).get();

		// when

		// consumer will run on different thread, hence, we need to make a wait here to
		// process.
		// block current thread for given ms.

		CountDownLatch latch = new CountDownLatch(1);
		latch.await(3000, TimeUnit.MILLISECONDS);

		// then
		verify(consumerSpy, times(1)).onMessage(isA(ConsumerRecord.class), isA(Acknowledgment.class));
		verify(paymentServiceSpy, times(1)).processOrder(isA(ConsumerRecord.class));
		log.info("Test, Verify finished");
	}

	@Test
	void testPublishOrder_invalidCase_emptyComponent()
			throws InterruptedException, ExecutionException, JsonProcessingException {

		// as Not retry exception added, in consumer config, error handler of
		// kakfaconsumerCotainerListner
		// given

		String orderJson = "{\"orderEventType\" : \"CREATE\", \"timestamp\" : \"12:12:12\" , \"component\" : [] }";

		kafkaTemplate.sendDefault(orderJson).get();

		// when //

		// consumer will run on different thread, hence, we need to make a wait here to
		// process.
		// block current thread for given ms.

		CountDownLatch latch = new CountDownLatch(1);
		latch.await(3000, TimeUnit.MILLISECONDS);

		// then
		// Won't do retry, as Not retry exception added for illegal arument exception if
		// empty component.
		verify(consumerSpy, times(1)).onMessage(isA(ConsumerRecord.class), isA(Acknowledgment.class));
//		verify(paymentServiceSpy, times(4)).processOrder(isA(ConsumerRecord.class));

		log.info("Test, Verify finished");
	}

	@Test
	void testPublishOrder_invalidCase_NetworkExceptionThrownToRetryTest()
			throws InterruptedException, ExecutionException, JsonProcessingException {

		// given

		// component name to 'Simulate Network Failure error' to throw
		// recoverableAccesException to attempt retry.

		String orderJson = "{\"orderEventType\" : \"CREATE\", \"timestamp\" : \"12:12:12\" ,"
				+ " \"component\" : [ { \"Simulate Network Failure error\": \"NewTestComponnent\","
				+ "\"componentType\" :\"lowerComponent\", \"module\": \" Test MOdule\","
				+ "\"units\": \"quaunity\",\"description\":\"usage componennt\"} ] }";

		kafkaTemplate.sendDefault(orderJson).get();

		// when //

		// consumer will run on different thread, hence, we need to make a wait here to
		// process.
		// block current thread for given ms.

		CountDownLatch latch = new CountDownLatch(1);
		latch.await(3000, TimeUnit.MILLISECONDS);

		// then
		// backoff is set on the error handler to 2 time to retry
		verify(consumerSpy, times(2)).onMessage(isA(ConsumerRecord.class), isA(Acknowledgment.class));
//		verify(paymentServiceSpy, times(4)).processOrder(isA(ConsumerRecord.class));

		var configs = new HashMap<>(KafkaTestUtils.consumerProps("Order-Event-Group", "true", embeddedKafkaBroker));
		configs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

		consumer = new DefaultKafkaConsumerFactory(configs, new IntegerDeserializer(), new StringDeserializer())
				.createConsumer();
		embeddedKafkaBroker.consumeFromEmbeddedTopics(consumer, topic + ".RETRY");

		ConsumerRecord<Integer, String> consumerRecord = KafkaTestUtils.getSingleRecord(consumer, topic + ".RETRY");

		log.info("Test, Verify finished, retry Consumer received Csonusmer recored :: " + consumerRecord.value());
		assertEquals(orderJson, consumerRecord.value());
	}

//	@Test
//	@Transactional
//	void testPublishOrderUpdate() throws InterruptedException, ExecutionException, JsonProcessingException {
//		// given
//		String orderJson = "{\"orderEventType\" : \"CREATE\", \"timestamp\" : \"12:12:12\" , \"component\" : [ { \"componentName\": \"NewTestComponnent\","
//				+ "\"componentType\" :\"lowerComponent\", \"module\": \" Test MOdule\","
//				+ "\"units\": \"quaunity\",\"description\":\"usage componennt\"} ] }";
//
//		Order order = objectMapper.readValue(orderJson, Order.class);
////		orderServiceImpl.saveOrder(order);
//
//		Order order2 = orderServiceImpl.getOrder(1552);
//
//		order2.setTimestamp(LocalTime.now());
//
//		// send for creation
////		kafkaTemplate.sendDefault(objectMapper.writeValueAsString(order)).get();
//
//		Order optionalOrder = order2;
//
////		Order optionalOrder = orderServiceImpl.getOrder(order.getOrderId());
//		if (optionalOrder != null) {
//
////			log.info("Size of Comfpfonent in Order {} " + optionalOrder.getComponent().size()); // Triggers
//			// initialization
//
//			Order newOrder = optionalOrder; // get();
//
//			newOrder.setOrderEventType(OrderType.UPDATE);
//			newOrder.setTimestamp(LocalTime.now());
//
//			// send for update.
//			kafkaTemplate.sendDefault(newOrder.getOrderId(), objectMapper.writeValueAsString(newOrder)).get();
//
//			CountDownLatch latch = new CountDownLatch(1);
//			latch.await(3000, TimeUnit.MILLISECONDS);
//
//			// then
//			verify(consumerSpy, times(1)).onMessage(isA(ConsumerRecord.class), isA(Acknowledgment.class));
////		verify(paymentServiceSpy, times(1)).processOrder(isA(ConsumerRecord.class));
//			log.info("Test, Verify finished");
//
////			Order savedOrder = orderServiceImpl.getOrder(newOrder.getOrderId());
//
////			assertTrue(savedOrder.getComponent().stream()
////					.anyMatch(component2 -> component2.getComponentName().equals(component.getComponentName())));
//
//		}
//
//	}
}
