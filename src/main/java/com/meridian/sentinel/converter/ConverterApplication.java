package com.meridian.sentinel.converter;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.ConfigurableApplicationContext;

@SpringBootApplication
@ConfigurationPropertiesScan
public class ConverterApplication {

    public static void main(String[] args) {
        SpringApplication application = new SpringApplication(ConverterApplication.class);
        application.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext context = application.run(args);
        int exitCode = SpringApplication.exit(context);
        if (hasCommand(args)) {
            System.exit(exitCode);
        }
    }

    private static boolean hasCommand(String[] args) {
        for (String argument : args) {
            if (!argument.startsWith("--")) {
                return true;
            }
        }
        return false;
    }
}
