package com.airbus.acm.prodectservice;

import java.util.Optional;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.stereotype.Service;

import com.airbus.acm.prodectservice.order.model.Component;
import com.airbus.acm.prodectservice.order.model.Order;
import com.airbus.acm.prodectservice.order.repository.OrderRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class PaymentService {

	@Autowired
	ObjectMapper objectMapper;

	@Autowired
	OrderRepository orderRepository;

	public void processOrder(ConsumerRecord<Integer, String> consumerRecord)
			throws JsonMappingException, JsonProcessingException {

		Order order = objectMapper.readValue(consumerRecord.value(), Order.class);

		// added this if statement, just to manually trigger exception which will do
		// retry since we added RetryException in defaultErrorHandler to handle.
		// and defaultErrorHandler will not retry for the IllegalArubmentExction for
		// which we added in NoTRetryException in defaultErrorHandler

		if (!order.getComponent().isEmpty()
				&& order.getComponent().get(0).getComponentName().equalsIgnoreCase("Simulate Network Failure error")) {
			throw new RecoverableDataAccessException(
					"Some Network issues, will keep retry attempts of mentioned times");
		}

		switch (order.getOrderEventType()) {
		case CREATE: {

			validate(order);
			orderRepository.save(order);
			log.info("Order taken from Consumer Record {} saved ::", order.getOrderId());
			break;
		}
		case UPDATE: {

			log.info("-------------Its an Update.. ----------------");

			Optional<Order> optional = orderRepository.findById(order.getOrderId());

			if (optional.isPresent()) {
				log.info("-------------------Exising Order is present ::------------------");
				Order order2 = optional.get();
				Component component = Component.builder().componentName("Update new componenet")
						.componentType("Update of new Component").description("Update of new Component")
						.units("Update of new Units component:").build();

				component.setPaymentOrder(order2);
				order2.getComponent().add(component);

				orderRepository.save(order2);
				log.info("----------- -------- Component updated :: {} ", order2.getOrderId());
			}
			break;
		}
		default:
			throw new IllegalArgumentException("Unexpected value: from Order id:: {}" + order.getOrderId());
		}
	}

	private void validate(Order order) {

		// defaultErrorHandler will not retry for the IllegalArubmentExction for
		// which we added in NoTRetryException in defaultErrorHandler

		if (order.getComponent().isEmpty()) {
			log.info("Component must be given for the order id :: {}", order.getOrderId());
			throw new IllegalArgumentException("Component must be given for the order id :: " + order.getOrderId());
		}
	}
}
