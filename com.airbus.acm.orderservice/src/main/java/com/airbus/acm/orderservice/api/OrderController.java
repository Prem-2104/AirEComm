package com.airbus.acm.orderservice.api;

import java.time.LocalTime;
import java.util.Arrays;
import java.util.Optional;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.airbus.acm.orderservice.dto.ComponentDTO;
import com.airbus.acm.orderservice.dto.OrderDTO;
import com.airbus.acm.orderservice.dto.OrderType;
import com.airbus.acm.orderservice.event.OrderEvent;
import com.airbus.acm.orderservice.kafka.OrderEventProducer;
import com.airbus.acm.orderservice.model.Component;
import com.airbus.acm.orderservice.model.Order;
import com.airbus.acm.orderservice.service.impl.OrderServiceImpl;
import com.fasterxml.jackson.core.JsonProcessingException;

import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;

@RestController
@RequestMapping("/Orders")
@Slf4j
public class OrderController {

	@Autowired
	OrderEventProducer eventProducer;

	@Autowired
	OrderServiceImpl orderServiceImpl;

	@PostMapping("v1/save")
	public ResponseEntity<OrderDTO> placeOrder(@RequestBody @Valid OrderDTO orderDTO) throws JsonProcessingException {

		log.info("Order Placed Successfully");
		log.info("Order event is created");

//		Component component = getDummyComponent();

		ComponentDTO component = orderDTO.getComponentDTO();

		OrderEvent orderEvent = null;
		if (component != null) {

			Component component2 = Component.builder().componentName(component.getComponentName())
					.componentType(component.getComponentType()).description(component.getDescription())
					.module(component.getModule()).units(component.getUnits()).build();

//		Order order = new Order();
			Order order = Order.builder().component(Arrays.asList(component2)).orderEventType(OrderType.CREATE)
					.timestamp(LocalTime.now()).build();
			component2.setPaymentOrder(order);
//		Order order = new Order(orderDTO.getOrderId(), OrderType.CREATE, LocalTime.now(), Arrays.asList(component));
			orderEvent = new OrderEvent(1, order);
		} else {
			orderEvent = new OrderEvent();
		}
//		order.getComponent().add(component2);

		// save is done in Consumer side, for now disabled
//		orderServiceImpl.saveOrder(order);

		/* Non blocking approach */
		eventProducer.sendMessage(orderEvent);

		/* below are Blocking approach */
//
//		try {
//			eventProducer.sendMessage_Approach2(orderEvent);
//		} catch (JsonProcessingException | InterruptedException | ExecutionException | TimeoutException e) {
//			// TODO Auto-generated catch block
//			e.printStackTrace();
//		}

		log.info("Order event sent to Kafka Tempalte as producer call");

		return ResponseEntity.status(HttpStatus.CREATED).body(orderDTO);
	}

	private Component getDummyComponent() {
		Component component = new Component();
		component.setComponentName("Engine_left_VPR_one");
		component.setDescription("some description");
		component.setComponentType("InnerValve" + "");
		component.setUnits("quantity");
		component.setModule("Some Module");
		return component;
	}

	@PutMapping("v1/update")
	public ResponseEntity<?> updateOrder(@RequestBody @Valid OrderDTO orderDTO) throws JsonProcessingException {

		log.info("Order Placed Successfully");

		log.info("Order event is created");

		if (orderDTO.getOrderType() == null) {
			return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Order Type is missing in the OrderDTO");
		}

		if (orderDTO.getOrderId() == null) {
			return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Order ID is missing in the OrderDTO");
		}

//		Component component = getDummyComponent();
//		Order order = Order.builder().component(Arrays.asList(component)).orderEventType(OrderType.UPDATE)
//				.timestamp(LocalTime.now()).orderId(orderDTO.getOrderId()).build();

//		Order order = new Order(orderDTO.getOrderId(), orderDTO.getOrderType(), LocalTime.now(),
//				Arrays.asList(component));

		Order order = orderServiceImpl.getOrder(orderDTO.getOrderId());

		if (order != null) {

			Optional<Component> componentValue = order.getComponent().stream()
					.filter(component -> component.getComponentId() == orderDTO.getComponentDTO().getComponentId())
					.findFirst();

			if (componentValue.isPresent()) {
				log.info("Component Id Present");
				componentValue.get().setComponentName(orderDTO.getComponentDTO().getComponentName());
				componentValue.get().setComponentType(orderDTO.getComponentDTO().getComponentType());
				componentValue.get().setModule(orderDTO.getComponentDTO().getModule());
				componentValue.get().setUnits(orderDTO.getComponentDTO().getUnits());
				componentValue.get().setDescription(orderDTO.getComponentDTO().getDescription());
			} else
				log.info("Components Not found in dB");

			order.setOrderEventType(OrderType.UPDATE);
			order.setTimestamp(LocalTime.now());

			/* Non blocking approach */
			OrderEvent orderEvent = new OrderEvent(1, order);

			// save is done in Consumer side, for now disabled here
//			orderServiceImpl.saveOrder(order);
			eventProducer.sendMessage(orderEvent);
			log.info("Order Successfully Updated in DB");
		} else
			log.info("Update failed,Order not exist in DB, Hence, Message didn't sent to Consumer");

		/* below are Blocking approach */
//
//		try {
//			eventProducer.sendMessage_Approach2(orderEvent);
//		} catch (JsonProcessingException | InterruptedException | ExecutionException | TimeoutException e) {
//			// TODO Auto-generated catch block
//			e.printStackTrace();
//		}

		log.info("Order event sent to Kafka Tempalte as producer call");

		return ResponseEntity.status(HttpStatus.CREATED).body(orderDTO);
	}

}
