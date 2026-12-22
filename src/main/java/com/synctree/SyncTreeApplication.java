package com.synctree;

import com.synctree.config.SyncTreeProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(SyncTreeProperties.class)
public class SyncTreeApplication {

    public static void main(String[] args) {
        SpringApplication.run(SyncTreeApplication.class, args);
    }
}
