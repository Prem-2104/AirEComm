package com.airbus.acm.prodectservice.order.model;

import com.fasterxml.jackson.annotation.JsonBackReference;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OneToOne;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

@Entity
@Table(name = "Components")

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Component {

	@Id
	@GeneratedValue
	Integer componentId;

	String componentName;
	String componentType;
	String module;
	String units;
	String description;

	@OneToOne
	@JoinColumn(name = "orderId")
	@ToString.Exclude
	@JsonBackReference
	Order paymentOrder;
}
