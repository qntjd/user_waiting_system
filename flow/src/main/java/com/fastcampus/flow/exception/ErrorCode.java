package com.fastcampus.flow.exception;

import lombok.AllArgsConstructor;

import java.util.Queue;

import org.springframework.http.HttpStatus;

@AllArgsConstructor
public enum ErrorCode {
    QUEUE_ALREADY_REGISTERED_USER(HttpStatus.CONFLICT, "UQ-0001", "Already registered in queue"),
    QUEUE_NOT_ALLOWED_USER(HttpStatus.FORBIDDEN,"UQ-0002","Not allowed to enter yet"),
    ADMIN_KEY_INVALID(HttpStatus.UNAUTHORIZED, "UQ-0003", "Invalid admin key");

    private final HttpStatus httpStatus;
    private final String code;
    private final String reason;

    public ApplicationException build() {
        return new ApplicationException(httpStatus, code, reason);
    }

    public ApplicationException build(Object ...args) {
        return new ApplicationException(httpStatus, code, reason.formatted(args));
    }
}
