package com.airbus.acm.orderservice.api;

import java.util.stream.Collectors;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;

import lombok.extern.slf4j.Slf4j;

@ControllerAdvice
@Slf4j
public class OrderControllerAdvice {

	@ExceptionHandler(MethodArgumentNotValidException.class)
	public ResponseEntity<?> handleException(MethodArgumentNotValidException ex) {

		String errors = ex.getBindingResult().getFieldErrors().stream()
				.map(error -> error.getField() + " - " + error.getDefaultMessage()).sorted()
				.collect(Collectors.joining(","));

		log.info("Errors collected :: {} ", errors);

		return new ResponseEntity<>(errors, HttpStatus.BAD_REQUEST);

//		return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("OrderDTO instance not assigned with ComponenetDTO");
	}
}
