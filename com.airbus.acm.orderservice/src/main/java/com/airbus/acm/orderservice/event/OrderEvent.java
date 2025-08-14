package com.airbus.acm.orderservice.event;

import com.airbus.acm.orderservice.model.Order;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderEvent {

	Integer eventId;
	Order order;
}
