package com.marketdata.bss;

import org.springframework.http.HttpStatus;

final class BssProblem extends RuntimeException {
    final HttpStatus status;
    final String code;

    BssProblem(HttpStatus status, String code) {
        super(code);
        this.status = status;
        this.code = code;
    }

    static BssProblem conflict(String code) {
        return new BssProblem(HttpStatus.CONFLICT, code);
    }

    static BssProblem badRequest(String code) {
        return new BssProblem(HttpStatus.BAD_REQUEST, code);
    }
}
