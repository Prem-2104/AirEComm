package com.airbus.acm.orderservice.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ComponentDTO {

	Integer componentId;
	String componentName;
	String componentType;
	String module;
	String units;
	String description;

}
