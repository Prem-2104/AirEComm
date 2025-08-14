package com.airbus.acm.orderservice.unit;

import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;

import com.airbus.acm.orderservice.api.OrderController;
import com.airbus.acm.orderservice.intg.TestUtil;
import com.airbus.acm.orderservice.kafka.OrderEventProducer;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

@WebMvcTest(OrderController.class)
@Slf4j
public class OrderEventsControllerUnitTests {

	@Autowired
	MockMvc mockMvc;

	@Autowired
	ObjectMapper objectMapper;

	@MockitoBean
	OrderEventProducer orderEventProducer;

	@Test
	void testOrderEvent_invalidvalues() throws Exception {

//		when(orderEventProducer.sendMessage((OrderEvent) isA(OrderEvent.class))).thenReturn(null);

		String jsonOrderDto = objectMapper.writeValueAsString(TestUtil.invalid_OrderDto());

		var url = "/Orders/v1/save";

		String expectedError = "componentDTO - must not be null";

		mockMvc.perform(
				MockMvcRequestBuilders.post(url).content(jsonOrderDto).contentType(MediaType.APPLICATION_JSON_VALUE))
				.andExpect(status().is4xxClientError()).andExpect(content().string(expectedError));

		log.info("Unit test on Web Layer is finished ");

//		Mockito.mock(OrderEventProducer.class, null);
//		
//		
//		OrderController
	}

//	@Test
	void testOrderEvent() throws Exception {

//		when(orderEventProducer.sendMessage((OrderEvent) isA(OrderEvent.class))).thenReturn(null);

		String jsonOrderDto = objectMapper.writeValueAsString(TestUtil.newOrderDto());

		var url = "/Orders/v1/save";

		mockMvc.perform(
				MockMvcRequestBuilders.post(url).content(jsonOrderDto).contentType(MediaType.APPLICATION_JSON_VALUE))
				.andExpect(status().isCreated());

		log.info("Unit test on Web Layer is finished ");

//		Mockito.mock(OrderEventProducer.class, null);
//		
//		
//		OrderController
	}
}
