package com.airbus.acm.orderservice.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderDTO {

//	@NotNull
	Integer orderId;

//	@NotNull
//	@Valid
	ComponentDTO componentDTO;

//	@NotNull
	OrderType orderType;

//	@JsonFormat(pattern = "HH:MM:SS")
//	LocalTime timestamp;

//	List<ComponentDTO> components;
}
