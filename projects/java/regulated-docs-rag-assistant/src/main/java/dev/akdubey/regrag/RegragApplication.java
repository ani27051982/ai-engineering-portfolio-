package dev.akdubey.regrag;

import dev.akdubey.regrag.eval.EvalCli;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entry point of the regulated-docs RAG assistant. {@code java -jar app.jar} starts the HTTP API;
 * {@code java -jar app.jar eval run|gate ...} runs the eval command line without starting Spring.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
public class RegragApplication {

    public static void main(String[] args) {
        if (args.length > 0 && args[0].equals("eval")) {
            EvalCli.main(args);
            return;
        }
        SpringApplication.run(RegragApplication.class, args);
    }
}
