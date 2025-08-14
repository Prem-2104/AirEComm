package com.airbus.acm.orderservice.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.airbus.acm.orderservice.model.Order;

@Repository
public interface OrderRepository extends JpaRepository<Order, Integer> {

}
