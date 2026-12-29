package dev.akdubey.llmobs;

import dev.akdubey.llmobs.cli.Cli;
import dev.akdubey.llmobs.config.ConfigException;
import dev.akdubey.llmobs.config.LlmobsProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entry point. With a CLI command ({@code evals run}, {@code evals gate}, {@code demo}) it runs that command without
 * starting the web server; otherwise it starts the collector and query service.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(LlmobsProperties.class)
public class LlmobsApplication {

    public static void main(String[] args) {
        if (args.length > 0 && Cli.handles(args[0])) {
            System.exit(Cli.run(args, System.out, System.err));
        }
        try {
            SpringApplication.run(LlmobsApplication.class, args);
        } catch (RuntimeException e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (t instanceof ConfigException) {
                    // A wrong setting: one line at the end of the log, and the exit code of bad input.
                    System.err.println("error: " + t.getMessage());
                    System.exit(ConfigException.EXIT_CODE);
                }
            }
            throw e;
        }
    }
}
