package com.airbus.acm.orderservice.service.impl;

import java.util.Optional;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.airbus.acm.orderservice.model.Order;
import com.airbus.acm.orderservice.repository.OrderRepository;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class OrderServiceImpl {

	@Autowired
	OrderRepository orderRepository;

	public void saveOrder(Order order) {
//		orderRepository.save(order);
//		log.info("Order Successfully save in DB");
	}

	public Order getOrder(Integer orderId) {
		Optional<Order> orderValue = orderRepository.findById(orderId);

		if (orderValue.isEmpty()) {
			log.info("Order Update Failed Due to No Order exist for the given Order ");
		}

		return orderValue.get();
	}
}
