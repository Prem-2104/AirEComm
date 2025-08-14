package com.airbus.acm.prodectservice.order.service;

import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.airbus.acm.prodectservice.order.model.FailureRecord;
import com.airbus.acm.prodectservice.order.repository.FailureRecordRepository;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class FailureRecordServiceImpl {

	@Autowired
	FailureRecordRepository failureRecordRepository;

	public void save(ConsumerRecord<Integer, String> consumerRecord, Exception ex, String status) {

		FailureRecord failureRecord = FailureRecord.builder().errorRecord(consumerRecord.value() + "")
				.key(consumerRecord.key()).topic(consumerRecord.topic()).offset_value(consumerRecord.offset())
				.partition(consumerRecord.partition()).exceptionRootCause(ex.getMessage()).status(status).build();

		failureRecordRepository.save(failureRecord);

		log.info("One failure Record stored in Table");
	}

	public List<FailureRecord> findAllbyStatus() {
		String status = "RETRY";
		failureRecordRepository.findAllByStatus(status);
		return null;
	}
}