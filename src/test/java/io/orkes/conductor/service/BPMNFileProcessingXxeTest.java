/*
 * Copyright 2024 Orkes, Inc.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package io.orkes.conductor.service;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.xml.sax.SAXException;

/**
 * Regression tests for the XML External Entity (XXE / CWE-611) hardening of the BPMN importer. A
 * malicious BPMN document must never be able to resolve external entities to read local files or
 * reach internal hosts, while well-formed BPMN must continue to import.
 */
class BPMNFileProcessingXxeTest {

  private static final String VALID_BPMN =
      "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          + "<definitions xmlns=\"http://www.omg.org/spec/BPMN/20100524/MODEL\" "
          + "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" "
          + "targetNamespace=\"http://example.com/bpmn\">"
          + "<process id=\"Process_1\" isExecutable=\"true\">"
          + "<startEvent id=\"StartEvent_1\" name=\"Start\"><outgoing>Flow_1</outgoing></startEvent>"
          + "<task id=\"Task_1\" name=\"Task\"><incoming>Flow_1</incoming><outgoing>Flow_2</outgoing></task>"
          + "<endEvent id=\"EndEvent_1\" name=\"End\"><incoming>Flow_2</incoming></endEvent>"
          + "<sequenceFlow id=\"Flow_1\" sourceRef=\"StartEvent_1\" targetRef=\"Task_1\"/>"
          + "<sequenceFlow id=\"Flow_2\" sourceRef=\"Task_1\" targetRef=\"EndEvent_1\"/>"
          + "</process></definitions>";

  @Test
  void wellFormedBpmnStillParses(@TempDir Path tempDir) throws Exception {
    List<Map<String, Object>> result =
        new BPMNFileProcessing().parseBpmnFile(VALID_BPMN, "valid.bpmn", tempDir.toString());
    assertNotNull(result);
    assertFalse(result.isEmpty(), "A valid BPMN document should still import");
  }

  @Test
  void externalEntityFileReadIsRejected(@TempDir Path tempDir) throws Exception {
    // Stand-in for a sensitive file such as the service-account / IRSA token on the pod.
    Path secret = tempDir.resolve("secret.txt");
    String secretContent = "TOP-SECRET-TOKEN-" + secret.hashCode();
    Files.writeString(secret, secretContent);

    String fileUri = secret.toUri().toString();
    String payload =
        "<?xml version=\"1.0\"?>"
            + "<!DOCTYPE definitions [ <!ENTITY xxe SYSTEM \""
            + fileUri
            + "\"> ]>"
            + "<definitions xmlns=\"http://www.omg.org/spec/BPMN/20100524/MODEL\">"
            + "<process id=\"p\"><startEvent id=\"s\" name=\"&xxe;\"/></process></definitions>";

    SAXException ex =
        assertThrows(
            SAXException.class,
            () -> new BPMNFileProcessing().parseBpmnFile(payload, "xxe.bpmn", tempDir.toString()),
            "DOCTYPE must be rejected so the external entity is never resolved");
    // The secret content must never leak into the parser error / result.
    assertFalse(
        String.valueOf(ex.getMessage()).contains(secretContent),
        "The external entity must not have been resolved");
  }

  @Test
  void parameterEntityExternalDtdIsRejected(@TempDir Path tempDir) {
    // The blind-XXE shape from the pentest: an external parameter entity pulling in a DTD.
    String payload =
        "<?xml version=\"1.0\"?>"
            + "<!DOCTYPE definitions [ <!ENTITY % dtd SYSTEM \"http://127.0.0.1:1/evil.dtd\"> %dtd; ]>"
            + "<definitions xmlns=\"http://www.omg.org/spec/BPMN/20100524/MODEL\">"
            + "<process id=\"p\"/></definitions>";

    assertThrows(
        SAXException.class,
        () -> new BPMNFileProcessing().parseBpmnFile(payload, "xxe-dtd.bpmn", tempDir.toString()),
        "External parameter entities / DTDs must be rejected");
  }

  @Test
  void wellFormedBpmnDoesNotTouchTheNetwork(@TempDir Path tempDir) {
    // A DOCTYPE referencing an unreachable host must fail fast on the DOCTYPE rather than
    // attempting (and timing out on) the network fetch.
    long start = System.nanoTime();
    assertThrows(
        SAXException.class,
        () -> {
          String payload =
              "<?xml version=\"1.0\"?>"
                  + "<!DOCTYPE definitions SYSTEM \"http://169.254.169.254/latest/meta-data/\">"
                  + "<definitions xmlns=\"http://www.omg.org/spec/BPMN/20100524/MODEL\">"
                  + "<process id=\"p\"/></definitions>";
          new BPMNFileProcessing().parseBpmnFile(payload, "ssrf.bpmn", tempDir.toString());
        });
    long elapsedMs = (System.nanoTime() - start) / 1_000_000;
    assertTrue(elapsedMs < 5_000, "Parsing must fail fast on DOCTYPE, not attempt the SSRF fetch");
  }

  @Test
  void externalEntitiesCanBeReEnabledViaProperty(@TempDir Path tempDir) throws Exception {
    // A document carrying a (harmless, internal) DOCTYPE is rejected by default...
    String withDoctype =
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
            + "<!DOCTYPE definitions [ <!ENTITY who \"world\"> ]>"
            + VALID_BPMN.substring(VALID_BPMN.indexOf("<definitions"));

    assertThrows(
        SAXException.class,
        () ->
            new BPMNFileProcessing().parseBpmnFile(withDoctype, "doctype.bpmn", tempDir.toString()),
        "DOCTYPE must be rejected while hardening is on");

    // ...but the escape hatch restores the legacy permissive behaviour.
    System.setProperty(BPMNFileProcessing.EXTERNAL_ENTITIES_ALLOWED_PROPERTY, "true");
    try {
      List<Map<String, Object>> result =
          new BPMNFileProcessing().parseBpmnFile(withDoctype, "doctype.bpmn", tempDir.toString());
      assertNotNull(result);
      assertFalse(result.isEmpty(), "With the flag on, a DOCTYPE must be accepted again");
    } finally {
      System.clearProperty(BPMNFileProcessing.EXTERNAL_ENTITIES_ALLOWED_PROPERTY);
    }
  }
}
