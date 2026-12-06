"""Supervise a native worker while keeping its control stream isolated from output."""

from __future__ import annotations

import codecs
import io
import os
import secrets
import select
import selectors
import socket
import subprocess
import sys
import threading
from collections.abc import Callable
from contextlib import ExitStack
from pathlib import Path
from typing import IO, Any, BinaryIO

_DIAGNOSTIC_BYTES = 64 * 1024
_HANDSHAKE_BYTES = 512
_UTF8_ERRORS = "marionette_surrogatepass_replace"

_WINDOWS_JOB_HANDLE: int | None = None


def _bind_windows_process_tree() -> None:
    """Make this supervisor and every descendant die with the supervisor."""
    global _WINDOWS_JOB_HANDLE
    if os.name != "nt" or _WINDOWS_JOB_HANDLE is not None:
        return

    import ctypes
    from ctypes import wintypes

    class _IoCounters(ctypes.Structure):
        _fields_ = [
            ("ReadOperationCount", ctypes.c_ulonglong),
            ("WriteOperationCount", ctypes.c_ulonglong),
            ("OtherOperationCount", ctypes.c_ulonglong),
            ("ReadTransferCount", ctypes.c_ulonglong),
            ("WriteTransferCount", ctypes.c_ulonglong),
            ("OtherTransferCount", ctypes.c_ulonglong),
        ]

    class _BasicLimitInformation(ctypes.Structure):
        _fields_ = [
            ("PerProcessUserTimeLimit", ctypes.c_longlong),
            ("PerJobUserTimeLimit", ctypes.c_longlong),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        ]

    class _ExtendedLimitInformation(ctypes.Structure):
        _fields_ = [
            ("BasicLimitInformation", _BasicLimitInformation),
            ("IoInfo", _IoCounters),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.CreateJobObjectW.argtypes = (ctypes.c_void_p, wintypes.LPCWSTR)
    kernel32.CreateJobObjectW.restype = wintypes.HANDLE
    kernel32.SetInformationJobObject.argtypes = (
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
    )
    kernel32.SetInformationJobObject.restype = wintypes.BOOL
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    kernel32.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
    kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel32.CloseHandle.restype = wintypes.BOOL

    handle = kernel32.CreateJobObjectW(None, None)
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())

    assigned = False
    try:
        limits = _ExtendedLimitInformation()
        limits.BasicLimitInformation.LimitFlags = 0x00002000
        if not kernel32.SetInformationJobObject(
            handle, 9, ctypes.byref(limits), ctypes.sizeof(limits)
        ):
            raise ctypes.WinError(ctypes.get_last_error())
        if not kernel32.AssignProcessToJobObject(handle, kernel32.GetCurrentProcess()):
            raise ctypes.WinError(ctypes.get_last_error())
        assigned = True
    finally:
        if not assigned:
            kernel32.CloseHandle(handle)

    # The handle is deliberately non-inherited and never closed explicitly.
    # Windows closes it if the supervisor exits normally or is terminated,
    # and JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE then kills every descendant. This
    # remains effective after the supervisor is already gone without requiring
    # a racy process enumeration by the host.
    _WINDOWS_JOB_HANDLE = int(handle)


def _surrogatepass_replace(error: UnicodeError) -> tuple[str | bytes, int]:
    """Preserve encoded surrogates, but make arbitrary native bytes printable."""
    if not isinstance(error, UnicodeDecodeError):
        raise error
    data = error.object
    start = error.start
    if start + 3 <= len(data):
        first, second, third = data[start : start + 3]
        if first == 0xED and 0xA0 <= second <= 0xBF and 0x80 <= third <= 0xBF:
            codepoint = ((second & 0x3F) << 6) | (third & 0x3F)
            return chr(0xD000 + codepoint), start + 3
    return "\ufffd", max(error.end, start + 1)


codecs.register_error(_UTF8_ERRORS, _surrogatepass_replace)


def _routing_fields(wire: Any, packet: bytes) -> tuple[str, str]:
    unpacker = wire.msgpack.Unpacker(
        io.BytesIO(packet),
        read_size=256,
        raw=False,
        strict_map_key=True,
    )
    if unpacker.read_map_header() == 3 and unpacker.unpack() == "type":
        message_type = unpacker.unpack()
        if unpacker.unpack() == "id":
            request_id = unpacker.unpack()
            if isinstance(message_type, str) and isinstance(request_id, str):
                return message_type, request_id

    # Map ordering is not part of the envelope contract. Unpack only the outer
    # envelope when fields are reordered, leaving its binary payload opaque.
    envelope = wire.msgpack.unpackb(packet, raw=False, strict_map_key=True)
    message_type, request_id = envelope["type"], envelope["id"]
    if not isinstance(message_type, str) or not isinstance(request_id, str):
        raise ValueError("worker envelope routing fields must be strings")
    return message_type, request_id


class _PacketWriter:
    """Write complete framed packets without interleaving concurrent producers."""

    def __init__(self, stream: BinaryIO, wire: Any) -> None:
        self._stream = stream
        self._wire = wire
        self._lock = threading.Lock()

    def packet(self, packet: bytes) -> None:
        with self._lock:
            for part in (self._wire.frame_header(len(packet)), packet):
                with memoryview(part) as view:
                    offset = 0
                    while offset < len(view):
                        written = self._stream.write(view[offset : offset + self._wire.CHUNK_BYTES])
                        if written is None or written <= 0:
                            raise EOFError("supervisor stdout stopped accepting bytes")
                        offset += written
            self._stream.flush()

    def event(self, request_id: str, kind: str, text: str) -> None:
        if text:
            self.packet(
                self._wire.encode_message(
                    {
                        "type": "event",
                        "id": request_id,
                        "kind": kind,
                        "data": {"text": text},
                    }
                )
            )


class _OutputCapture:
    """Drain the guest's output pipes and attribute chunks to an execution."""

    def __init__(
        self,
        stdout: IO[bytes],
        stderr: IO[bytes],
        writer: _PacketWriter,
        notify_failure: Callable[[], None],
        chunk_bytes: int,
    ) -> None:
        self._streams = {"stdout": stdout, "stderr": stderr}
        self._writer = writer
        self._notify_failure = notify_failure
        self._chunk_bytes = chunk_bytes
        self._selector = selectors.DefaultSelector()
        self._wake_read, self._wake_write = socket.socketpair()
        self._selector.register(self._wake_read, selectors.EVENT_READ)
        self._decoders = {
            kind: codecs.getincrementaldecoder("utf-8")(errors=_UTF8_ERRORS)
            for kind in self._streams
        }
        self._request_id: str | None = None
        self._next_request_id: str | None = None
        self._switch_lock = threading.Lock()
        self._acknowledged = threading.Event()
        self._stopping = False
        self._failure: BaseException | None = None
        self._diagnostics = bytearray()
        self._thread = threading.Thread(target=self._read_output, daemon=True)

        for stream in self._streams.values():
            os.set_blocking(stream.fileno(), False)
            if os.name != "nt":
                self._selector.register(stream.fileno(), selectors.EVENT_READ)

    @property
    def diagnostics(self) -> bytes:
        return bytes(self._diagnostics)

    def start(self) -> None:
        self._thread.start()

    def switch(self, request_id: str | None) -> None:
        """Drain earlier bytes before changing their execution attribution."""
        with self._switch_lock:
            self._acknowledged.clear()
            self._raise_failure()
            self._next_request_id = request_id
            self._wake_write.send(b"\0")
            self._acknowledged.wait()
            self._raise_failure()

    def close(self) -> None:
        with self._switch_lock:
            self._acknowledged.clear()
            if self._thread.is_alive():
                self._stopping = True
                self._wake_write.send(b"\0")
                self._acknowledged.wait()
        self._thread.join()
        self._selector.close()
        self._wake_read.close()
        self._wake_write.close()
        self._raise_failure()

    def _raise_failure(self) -> None:
        if self._failure is not None:
            raise RuntimeError("native output capture failed") from self._failure

    def _emit(self, kind: str, text: str) -> None:
        if self._request_id is not None:
            self._writer.event(self._request_id, kind, text)

    def _drain(self) -> None:
        for kind, stream in self._streams.items():
            descriptor = stream.fileno()
            while True:
                try:
                    chunk = os.read(descriptor, self._chunk_bytes)
                except BlockingIOError:
                    break
                if not chunk:
                    if os.name != "nt" and descriptor in self._selector.get_map():
                        self._selector.unregister(descriptor)
                    break
                if kind == "stderr":
                    self._diagnostics.extend(chunk)
                    excess = len(self._diagnostics) - _DIAGNOSTIC_BYTES
                    if excess > 0:
                        del self._diagnostics[:excess]
                self._emit(kind, self._decoders[kind].decode(chunk))

    def _read_output(self) -> None:
        try:
            while True:
                ready = self._selector.select(0.02 if os.name == "nt" else None)
                self._drain()
                if not any(key.fileobj is self._wake_read for key, _ in ready):
                    continue
                self._wake_read.recv(64)
                for kind, decoder in self._decoders.items():
                    self._emit(kind, decoder.decode(b"", final=True))
                    decoder.reset()
                self._request_id = self._next_request_id
                self._acknowledged.set()
                if self._stopping:
                    return
        except BaseException as exc:
            self._failure = exc
            self._notify_failure()
        finally:
            self._acknowledged.set()


class _State:
    def __init__(self, wake: socket.socket) -> None:
        self.wake = wake
        self.exit_code: int | None = None
        self.input_error: BaseException | None = None
        self.lock = threading.Lock()

    def set_exit_code(self, code: int) -> None:
        with self.lock:
            self.exit_code = code
        self.notify()

    def set_input_error(self, error: BaseException) -> None:
        with self.lock:
            if self.input_error is None:
                self.input_error = error
        self.notify()

    def notify(self) -> None:
        try:
            self.wake.send(b"\0")
        except OSError:
            pass


def _wait_for_process(process: subprocess.Popen[bytes], state: _State) -> None:
    state.set_exit_code(process.wait())


class _GuestExitedBeforeConnect(RuntimeError):
    pass


def _accept_guest(
    listener: socket.socket,
    state: _State,
    wake_read: socket.socket,
    token: str,
    capture: _OutputCapture,
) -> tuple[socket.socket, bytes]:
    selector = selectors.DefaultSelector()
    selector.register(listener, selectors.EVENT_READ)
    selector.register(wake_read, selectors.EVENT_READ)
    connection: socket.socket | None = None
    handshake = bytearray()
    try:
        while True:
            for key, _ in selector.select():
                if key.fileobj is wake_read:
                    wake_read.recv(64)
                    capture._raise_failure()
                    if state.exit_code is not None and connection is None:
                        raise _GuestExitedBeforeConnect(
                            f"native guest exited with status {state.exit_code} before connecting"
                        )
                    continue
                if key.fileobj is listener:
                    connection, _ = listener.accept()
                    selector.unregister(listener)
                    listener.close()
                    selector.register(connection, selectors.EVENT_READ)
                    continue
                assert connection is not None
                chunk = connection.recv(_HANDSHAKE_BYTES + 1 - len(handshake))
                if not chunk:
                    raise EOFError("native guest closed during control handshake")
                handshake.extend(chunk)
                newline = handshake.find(b"\n")
                if newline < 0:
                    if len(handshake) > _HANDSHAKE_BYTES:
                        raise ValueError("native guest control handshake is too long")
                    continue
                supplied = bytes(handshake[:newline])
                if not secrets.compare_digest(supplied, token.encode("ascii")):
                    raise PermissionError("native guest control handshake was rejected")
                selector.unregister(connection)
                return connection, bytes(handshake[newline + 1 :])
    except BaseException:
        if connection is not None:
            connection.close()
        raise
    finally:
        selector.close()


def _send_packet(control: socket.socket, packet: bytes, wire: Any) -> None:
    for part in (wire.frame_header(len(packet)), packet):
        with memoryview(part) as view:
            offset = 0
            while offset < len(view):
                try:
                    written = control.send(view[offset : offset + wire.CHUNK_BYTES])
                except BlockingIOError:
                    select.select([], [control], [])
                    continue
                if written == 0:
                    raise EOFError("native guest control stream stopped accepting bytes")
                offset += written


def _relay_host_input(
    stream: BinaryIO,
    control: socket.socket,
    capture: _OutputCapture,
    wire: Any,
    state: _State,
) -> None:
    decoder = wire.FrameDecoder()
    # The host may keep stdin open after the guest exits. A daemon blocked on
    # BufferedReader.read would retain its lock and abort Python finalization.
    descriptor = stream.fileno()
    try:
        while True:
            chunk = os.read(descriptor, wire.CHUNK_BYTES)
            if not chunk:
                try:
                    control.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
                return
            decoder.feed(chunk)
            while True:
                packet = decoder.pop()
                if packet is None:
                    break
                message_type, request_id = _routing_fields(wire, packet)
                if message_type == "exec":
                    capture.switch(request_id)
                _send_packet(control, packet, wire)
    except BaseException as exc:
        state.set_input_error(exc)


def _forward_packets(
    decoder: Any,
    capture: _OutputCapture,
    writer: _PacketWriter,
    wire: Any,
) -> None:
    while True:
        packet = decoder.pop()
        if packet is None:
            return
        message_type, _ = _routing_fields(wire, packet)
        if message_type == "exec.result":
            capture.switch(None)
        writer.packet(packet)


def _drain_control(
    control: socket.socket,
    decoder: Any,
    capture: _OutputCapture,
    writer: _PacketWriter,
    wire: Any,
) -> bool:
    """Forward all currently readable packets, returning false on control EOF."""
    while True:
        try:
            chunk = control.recv(wire.CHUNK_BYTES)
        except BlockingIOError:
            return True
        if not chunk:
            return False
        decoder.feed(chunk)
        _forward_packets(decoder, capture, writer, wire)
        if len(chunk) < wire.CHUNK_BYTES:
            return True


def _terminate(process: subprocess.Popen[bytes]) -> None:
    if process.returncode is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def run(worker: Path, wire: Any, *, args: tuple[str, ...] = ()) -> int:
    """Relay a worker's framed protocol, passing ``args`` after its guest handshake."""
    _bind_windows_process_tree()
    token = secrets.token_urlsafe(32)
    writer = _PacketWriter(sys.stdout.buffer, wire)

    with ExitStack() as resources:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        resources.callback(listener.close)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]

        wake_read, wake_write = socket.socketpair()
        resources.callback(wake_read.close)
        resources.callback(wake_write.close)
        state = _State(wake_write)

        process = subprocess.Popen(
            [sys.executable, "-u", str(worker), "--guest", str(port), token, *args],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        resources.callback(_terminate, process)
        assert process.stdout is not None and process.stderr is not None
        resources.callback(process.stdout.close)
        resources.callback(process.stderr.close)

        capture = _OutputCapture(
            process.stdout,
            process.stderr,
            writer,
            state.notify,
            wire.CHUNK_BYTES,
        )
        capture.start()
        waiter = threading.Thread(target=_wait_for_process, args=(process, state), daemon=True)
        waiter.start()

        failure: BaseException | None = None
        try:
            control, initial = _accept_guest(listener, state, wake_read, token, capture)
            resources.callback(control.close)
            # Header and payload are separate writes. Small host replies must
            # not wait for a delayed acknowledgment of their header.
            control.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            control.setblocking(False)

            input_thread = threading.Thread(
                target=_relay_host_input,
                args=(sys.stdin.buffer, control, capture, wire, state),
                daemon=True,
            )
            input_thread.start()

            decoder = wire.FrameDecoder()
            if initial:
                decoder.feed(initial)
                _forward_packets(decoder, capture, writer, wire)

            with selectors.DefaultSelector() as selector:
                selector.register(control, selectors.EVENT_READ)
                selector.register(wake_read, selectors.EVENT_READ)
                control_open = True
                while state.exit_code is None:
                    for key, _ in selector.select():
                        if key.fileobj is wake_read:
                            wake_read.recv(64)
                            capture._raise_failure()
                            if state.input_error is not None:
                                raise RuntimeError(
                                    "host-to-guest relay failed"
                                ) from state.input_error
                        elif control_open:
                            control_open = _drain_control(control, decoder, capture, writer, wire)
                            if not control_open:
                                selector.unregister(control)

                # The wait notification identifies the direct guest's exit.
                # Drain what is already buffered, but never wait for handles
                # inherited by an escaped descendant to reach EOF.
                if control_open:
                    _drain_control(control, decoder, capture, writer, wire)
                capture.switch(None)
        except BaseException as exc:
            if not isinstance(exc, _GuestExitedBeforeConnect):
                failure = exc
            if state.exit_code is None:
                _terminate(process)
        finally:
            try:
                capture.close()
            except BaseException as exc:
                if failure is None:
                    failure = exc
            waiter.join()

        exit_code = state.exit_code
        if exit_code is None:
            raise RuntimeError("native guest exit status is unavailable")
        if exit_code != 0 and capture.diagnostics:
            view = memoryview(capture.diagnostics)
            while view:
                written = os.write(2, view)
                view = view[written:]
        if failure is not None:
            raise failure
        return exit_code
