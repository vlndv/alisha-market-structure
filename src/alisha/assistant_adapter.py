"""Bounded interpretation selection. No model is used by default."""
from __future__ import annotations

import http.client
import os
import re
from queue import Empty, Queue
from threading import BoundedSemaphore, Thread
from time import monotonic
from typing import Protocol

from alisha.assistant_schema import EvidenceError, json_bytes, load_bounded
from alisha.confirmation_protocol import fingerprint

MAX_MODEL_INPUT = 16_000
MAX_MODEL_OUTPUT = 8_000
MODEL_TIMEOUT = 1.5
SELECTION = "RAGNATELA_LLM_SELECTION_V1"
LOCAL_UNCONFIGURED = "LOCAL_LLM_NOT_CONFIGURED"


class InterpretationAdapter(Protocol):
    identity: str
    mode: str
    configuration_sha256: str

    def interpret(self, request: bytes) -> bytes: ...


class DeterministicStub:
    """Test double. Its output is never represented as model inference."""

    identity = "fixture-deterministic"
    mode = "SYNTHETIC_STUB"
    configuration_sha256 = fingerprint({"adapter": identity})

    def interpret(self, request):
        view = load_bounded(request, MAX_MODEL_INPUT)
        return json_bytes(view["authoritative"] | {"claim_order": view["required_claim_ids"]})


class LocalLoopbackAdapter:
    """A direct, non-redirecting client for a separately approved local bridge."""

    mode = "VERIFIED_LOCAL_MODEL"

    def __init__(self, url, identity):
        endpoint = re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})/interpret", url)
        if endpoint is None or int(endpoint[1]) > 65535 or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,80}", identity):
            raise EvidenceError("Local inference requires a named model and a direct IPv4 loopback bridge")
        self.identity, self.port = identity, int(endpoint[1])
        self.configuration_sha256 = fingerprint({"identity": identity, "url": url, "timeout": MODEL_TIMEOUT})
        self._probed = False

    def _exchange(self, payload, deadline):
        def remaining():
            seconds = deadline - monotonic()
            if seconds <= 0:
                raise TimeoutError("Local interpretation timeout")
            return seconds

        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=remaining())
        try:
            connection.request("POST", "/interpret", body=payload, headers={"Content-Type": "application/json"})
            sock = connection.sock
            if sock is not None:
                sock.settimeout(remaining())
            with connection.getresponse() as response:
                if response.status != 200 or response.getheader("Content-Type", "").split(";")[0] != "application/json":
                    raise EvidenceError("Local bridge refused the inference contract")
                body = bytearray()
                while chunk := response.read1(min(4096, MAX_MODEL_OUTPUT + 1 - len(body))):
                    body.extend(chunk)
                    if len(body) > MAX_MODEL_OUTPUT:
                        raise EvidenceError("Oversized local bridge response")
                    if sock is not None and sock.fileno() >= 0:
                        sock.settimeout(remaining())
        finally:
            connection.close()
        result = load_bounded(bytes(body), MAX_MODEL_OUTPUT)
        if not isinstance(result, dict) or result.get("model_id") != self.identity:
            raise EvidenceError("Unrecognized local model identity")
        return result

    def interpret(self, request):
        if len(request) > MAX_MODEL_INPUT:
            raise EvidenceError("Local model context exceeds the configured bound")
        deadline = monotonic() + MODEL_TIMEOUT
        if not self._probed:
            probe = self._exchange(json_bytes({"contract": SELECTION, "synthetic_probe": True}), deadline)
            if probe.get("synthetic_probe") != "OK":
                raise EvidenceError("Local bridge has not passed its synthetic identity check")
            self._probed = True
        result = self._exchange(request, deadline)
        return json_bytes(result.get("selection"))


def configured_adapter():
    if os.environ.get("ALISHA_LOCAL_LLM_APPROVED") != "yes":
        return None
    url = os.environ.get("ALISHA_LOCAL_LLM_URL")
    identity = os.environ.get("ALISHA_LOCAL_LLM_MODEL")
    if not url or not identity:
        return None
    try:
        return LocalLoopbackAdapter(url, identity)
    except ValueError:
        return None


class InferenceSlot:
    """A single in-flight adapter call, including calls that ignore cancellation."""

    def __init__(self, adapter, *, timeout=MODEL_TIMEOUT):
        self.adapter, self.timeout = adapter, min(timeout, MODEL_TIMEOUT)
        self.available = BoundedSemaphore(1)

    def call(self, payload):
        if len(payload) > MAX_MODEL_INPUT:
            return None, "MODEL_CONTEXT_LIMIT"
        if not self.available.acquire(blocking=False):
            return None, "MODEL_BUSY"
        queue = Queue(maxsize=1)

        def invoke():
            try:
                result = self.adapter.interpret(payload)
                if not isinstance(result, bytes) or len(result) > MAX_MODEL_OUTPUT:
                    queue.put((None, "MODEL_OUTPUT_LIMIT"))
                else:
                    queue.put((result, None))
            except TimeoutError:
                queue.put((None, "MODEL_TIMEOUT"))
            except Exception:  # noqa: BLE001 - untrusted adapters can fail independently of the evidence read
                queue.put((None, "LOCAL_INFERENCE_FAILED"))
            finally:
                self.available.release()

        worker = Thread(target=invoke, name="confirmation-interpretation", daemon=True)
        try:
            worker.start()
        except RuntimeError:
            self.available.release()
            return None, "LOCAL_INFERENCE_FAILED"
        try:
            return queue.get(timeout=self.timeout)
        except Empty:
            return None, "MODEL_TIMEOUT"
