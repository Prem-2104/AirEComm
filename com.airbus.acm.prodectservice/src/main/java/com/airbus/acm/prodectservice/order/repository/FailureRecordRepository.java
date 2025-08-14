package com.airbus.acm.prodectservice.order.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.airbus.acm.prodectservice.order.model.FailureRecord;

@Repository
public interface FailureRecordRepository extends JpaRepository<FailureRecord, Integer> {

	List<FailureRecord> findAllByStatus(String status);
}
