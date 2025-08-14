package com.airbus.acm.prodectservice.scheduler;

import java.util.List;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.airbus.acm.prodectservice.PaymentService;
import com.airbus.acm.prodectservice.order.model.FailureRecord;
import com.airbus.acm.prodectservice.order.model.Order;
import com.airbus.acm.prodectservice.order.repository.FailureRecordRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class RetryScheduler {

	FailureRecordRepository failureRecordRepository;
	PaymentService paymentService;

	@Autowired
	ObjectMapper objectMapper;

	public RetryScheduler(FailureRecordRepository failureRecordRepository, PaymentService paymentService) {
		this.failureRecordRepository = failureRecordRepository;
		this.paymentService = paymentService;
	}

	@Scheduled(fixedRate = 10000)
	public void retryFailedRecord() {
		log.info("retry Failed Recored started Processing ------------------ ");
		List<FailureRecord> failureRecords = failureRecordRepository.findAllByStatus("RETRY");

		log.info("Retried all Failure Records from Database ---------");
		failureRecords.forEach(failedRecord -> {
			var consumerRecord = buildConsumerRecord(failedRecord);
			try {
				log.info(
						"------- Sending Consumer Recored built from FailedRecord to Payment service to reprocess and ");

				if (consumerRecord != null) {
					paymentService.processOrder(consumerRecord);

					log.info("-- Process order completed ----");

					failedRecord.setStatus("SUCCESS");
					failureRecordRepository.save(failedRecord);
					log.info("-- Failed Record Status updated from RETRY TO SUCESS ----");
				} else
					log.info("Consumer recored re build is empty");

			} catch (JsonProcessingException e) {
				log.info("Exception while re processing Consumer record ::" + e.getMessage());
			}

		});
	}

	private ConsumerRecord<Integer, String> buildConsumerRecord(FailureRecord failedRecord) {
		try {

			log.info("build consumer Record and update order :: componenet name from Simu error To Update_Simu Error");
			Order order = objectMapper.readValue(failedRecord.getErrorRecord(), Order.class);
			if (!order.getComponent().isEmpty()) {
				order.getComponent().get(0)
						.setComponentName("Updated_" + order.getComponent().get(0).getComponentName());
			}

			return new ConsumerRecord<>(failedRecord.getTopic(), failedRecord.getPartition(),
					failedRecord.getOffset_value(), failedRecord.getKey(), objectMapper.writeValueAsString(order));
		} catch (JsonProcessingException e) {
			log.info("Object reading from json error ::" + e.getMessage());
		}
		return null;
	}
}