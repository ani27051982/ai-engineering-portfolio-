package dev.frauddecisioning.api;

import dev.frauddecisioning.config.FraudProperties;
import dev.frauddecisioning.security.Actor;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Who is signed in, so that the web UI shows only what the person may do.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class MeController {

    /** GET /v1/me response. {@code signIn} is false when sign-in is off. */
    public record MeView(boolean signIn, String name, String fullName, List<String> roles) {
    }

    private final boolean signIn;

    public MeController(FraudProperties props) {
        this.signIn = !props.signIn().isOff();
    }

    @GetMapping(path = "/v1/me", produces = MediaType.APPLICATION_JSON_VALUE)
    public MeView me() {
        Actor actor = Actor.current();
        return new MeView(signIn, actor.name(), actor.fullName(), actor.roles().stream().sorted().toList());
    }
}
