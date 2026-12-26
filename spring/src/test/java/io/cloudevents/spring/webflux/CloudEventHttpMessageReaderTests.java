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
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link CloudEventHttpMessageReader}.
 */
class CloudEventHttpMessageReaderTests {

    private static final ResolvableType CLOUD_EVENT_TYPE = ResolvableType.forClass(CloudEvent.class);

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final CloudEventHttpMessageReader reader = new CloudEventHttpMessageReader();

    @Test
    void readMonoReadsBinaryEventWithEmptyBodyPublisher() {
        var request = MockServerHttpRequest.post("/events")
                .header("ce-specversion", "1.0")
                .header("ce-id", "42")
                .header("ce-source", "urn:example:source")
                .header("ce-type", "example.created")
                .body(Flux.empty());

        CloudEvent event = reader.readMono(CLOUD_EVENT_TYPE, request, Map.of()).block(TIMEOUT);

        assertThat(event).isNotNull();
        assertThat(event.getId()).isEqualTo("42");
        assertThat(event.getData()).isNull();
    }

    @Test
    void readReadsBinaryEventWithEmptyBodyPublisher() {
        var request = MockServerHttpRequest.post("/events")
                .header("ce-specversion", "1.0")
                .header("ce-id", "42")
                .header("ce-source", "urn:example:source")
                .header("ce-type", "example.created")
                .body(Flux.empty());

        List<CloudEvent> events = reader.read(CLOUD_EVENT_TYPE, request, Map.of()).collectList().block(TIMEOUT);

        assertThat(events).hasSize(1);
        assertThat(events.get(0).getId()).isEqualTo("42");
        assertThat(events.get(0).getData()).isNull();
    }

    @Test
    void readsBinaryEventWithSingleZeroLengthBuffer() {
        DataBuffer empty = DefaultDataBufferFactory.sharedInstance.wrap(new byte[0]);
        var request = MockServerHttpRequest.post("/events")
                .header("ce-specversion", "1.0")
                .header("ce-id", "42")
                .header("ce-source", "urn:example:source")
                .header("ce-type", "example.created")
                .body(Flux.just(empty));

        CloudEvent event = reader.readMono(CLOUD_EVENT_TYPE, request, Map.of()).block(TIMEOUT);

        assertThat(event).isNotNull();
        assertThat(event.getId()).isEqualTo("42");
        assertThat(event.getData()).isNull();
    }

    @Test
    void emptyRequestWithoutCloudEventHeadersStaysEmpty() {
        var request = MockServerHttpRequest.post("/events").body(Flux.empty());

        assertThat(reader.readMono(CLOUD_EVENT_TYPE, request, Map.of()).block(TIMEOUT)).isNull();
        assertThat(reader.read(CLOUD_EVENT_TYPE, request, Map.of()).collectList().block(TIMEOUT)).isEmpty();
    }

}
