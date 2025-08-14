package com.airbus.acm.prodectservice.order.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "FailureRecord")

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class FailureRecord {

	@Id
	@GeneratedValue
	private Integer id;

	@Column(length = 400)
	private String topic;
	private Integer partition;

	private Integer key;
	@Column(length = 6000)
	private String errorRecord;
	private String status;

	@Column(length = 6000)
	private String exceptionRootCause;
	private Long offset_value;

}
