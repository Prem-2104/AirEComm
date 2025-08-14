package com.airbus.acm.orderservice.intg;

import com.airbus.acm.orderservice.dto.ComponentDTO;
import com.airbus.acm.orderservice.dto.OrderDTO;
import com.airbus.acm.orderservice.dto.OrderType;
import com.airbus.acm.orderservice.event.OrderEvent;
import com.airbus.acm.orderservice.model.Order;

// util for test datas
public class TestUtil {

	public static OrderDTO invalid_OrderDto() {
		OrderDTO orderDto = new OrderDTO();

		orderDto.setOrderId(1234);

		orderDto.setOrderType(OrderType.CREATE);
		return orderDto;
	}

	public static OrderDTO newOrderDto() {
		OrderDTO orderDto = new OrderDTO();

		ComponentDTO componentDTO = new ComponentDTO();
		componentDTO.setComponentId(1234);

		orderDto.setComponentDTO(componentDTO);

		orderDto.setOrderType(OrderType.CREATE);
		orderDto.setOrderId(1234);
		return orderDto;
	}

	public static OrderEvent newOrderEvent() {
		Order order = new Order();
		return new OrderEvent(11232, order);
	}

	public static OrderEvent buildAnInvalid_OrderEvent() {
		// All empty
		Order order = new Order();
		return new OrderEvent();
	}

}
