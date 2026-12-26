/*
 * Copyright 2020-Present The CloudEvents Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.cloudevents.spring.webflux;

import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.Test;
import org.springframework.core.ResolvableType;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CloudEventHttpMessageReaderTests {

    private static final ResolvableType EVENT = ResolvableType.forClass(CloudEvent.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private final CloudEventHttpMessageReader reader = new CloudEventHttpMessageReader();

    private MockServerHttpRequest.BodyBuilder binaryRequest() {
        return MockServerHttpRequest.post("/events")
            .header("Ce-Specversion", "1.0")
            .header("ce-id", "42")
            .header("ce-source", "urn:example:source")
            .header("ce-type", "example.created")
            .header("ce-region", "west");
    }

    @Test
    void readMonoTreatsAnEmptyPublisherLikeAZeroLengthBuffer() {
        DataBuffer empty = DefaultDataBufferFactory.sharedInstance.wrap(new byte[0]);
        CloudEvent expected = reader.readMono(EVENT, binaryRequest().body(Flux.just(empty)), Map.of()).block(TIMEOUT);
        CloudEvent actual = reader.readMono(EVENT, binaryRequest().body(Flux.empty()), Map.of()).block(TIMEOUT);

        assertThat(actual).isNotNull().isEqualTo(expected);
        assertThat(actual.getData()).isNull();
        assertThat(actual.getExtension("region")).isEqualTo("west");
    }

    @Test
    void readEmitsExactlyOneBinaryEventWithoutData() {
        CloudEvent event = reader.read(EVENT, binaryRequest().body(Flux.empty()), Map.of()).single().block(TIMEOUT);

        assertThat(event.getId()).isEqualTo("42");
        assertThat(event.getData()).isNull();
    }

    @Test
    void emptyRequestWithoutEventHeadersStaysEmpty() {
        var request = MockServerHttpRequest.post("/events").body(Flux.empty());

        assertThat(reader.readMono(EVENT, request, Map.of()).blockOptional(TIMEOUT)).isEmpty();
        assertThat(reader.read(EVENT, request, Map.of()).collectList().block(TIMEOUT)).isEmpty();
    }

    @Test
    void emptyStructuredRequestWithBindingHeadersStaysEmpty() {
        var request = binaryRequest().contentType(MediaType.parseMediaType("application/cloudevents+json"))
            .body(Flux.empty());

        assertThat(reader.readMono(EVENT, request, Map.of()).blockOptional(TIMEOUT)).isEmpty();
    }

    @Test
    void bodyErrorsArePropagated() {
        var failure = new IllegalStateException("body read failed");
        var request = binaryRequest().body(Flux.error(failure));

        assertThatThrownBy(() -> reader.readMono(EVENT, request, Map.of()).block(TIMEOUT)).isSameAs(failure);
    }
}
