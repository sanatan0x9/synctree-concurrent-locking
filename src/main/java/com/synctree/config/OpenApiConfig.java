package com.synctree.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI syncTreeOpenAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("SYNCTREE — Concurrent Hierarchical Locking Engine API")
                        .version("1.0.0")
                        .description("Synchronize the hierarchy. Control the concurrency. "
                                + "Deadlock-free fine-grained top-down hierarchical locking over REST.")
                        .contact(new Contact().name("SYNCTREE Engineering")));
    }
}
