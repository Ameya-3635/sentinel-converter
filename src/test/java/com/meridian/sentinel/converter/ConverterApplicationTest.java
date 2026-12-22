package com.meridian.sentinel.converter;

import org.junit.jupiter.api.Test;

class ConverterApplicationTest {

    @Test
    void startsAsANonWebApplication() {
        ConverterApplication.main(new String[]{
                "--spring.main.web-application-type=none",
                "--spring.main.banner-mode=off"
        });
    }
}
