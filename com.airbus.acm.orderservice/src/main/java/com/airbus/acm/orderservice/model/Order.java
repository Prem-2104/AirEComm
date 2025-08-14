package com.airbus.acm.orderservice.model;

import java.time.LocalTime;
import java.util.List;

import com.airbus.acm.orderservice.dto.OrderType;
import com.fasterxml.jackson.annotation.JsonManagedReference;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

@Entity
@Table(name = "Orders")

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Order {

	@Id
	@GeneratedValue
	Integer orderId;

	@Enumerated(EnumType.STRING)
	OrderType orderEventType;

	LocalTime timestamp;

	@OneToMany(mappedBy = "paymentOrder", cascade = { CascadeType.ALL })
	@ToString.Exclude
	@JsonManagedReference
	List<Component> component;
}
