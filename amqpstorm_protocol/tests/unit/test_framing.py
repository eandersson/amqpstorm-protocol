import datetime
import random
import struct
import unittest
from array import array
from ctypes import c_ubyte
from unittest.mock import patch

from amqpstorm_protocol import encoding
from amqpstorm_protocol import exception
from amqpstorm_protocol import framing
from amqpstorm_protocol import spec
from amqpstorm_protocol.tests import factory

_LARGE_FRAME_MAX = 131072


def _make_parser(max_frame_size=_LARGE_FRAME_MAX):
    received = []
    parser = framing.FrameParser(
        lambda channel_id, value: received.append((channel_id, value)), max_frame_size
    )
    return parser, received


def _mixed_frame_stream():
    """One of every frame type, back to back, as a broker would send them."""
    stream = bytearray()
    framing.append_method_frame(
        stream,
        1,
        factory.build(spec.Basic.Deliver, consumer_tag="ctag", delivery_tag=7, routing_key="rk"),
    )
    framing.append_content_header_frame(
        stream, 1, 11, spec.Basic.Properties(content_type="text/plain", delivery_mode=2)
    )
    framing.append_frame(stream, spec.FRAME_BODY, 1, b"hello ")
    framing.append_frame(stream, spec.FRAME_BODY, 1, b"world")
    stream += framing.HEARTBEAT_FRAME
    framing.append_method_frame(
        stream, 2, factory.build(spec.Basic.Qos, prefetch_size=0, prefetch_count=5, global_=False)
    )
    return bytes(stream)


def _comparable(dispatched):
    """Dispatched frames as plain values, so two feeds can be compared for equality."""
    result = []
    for channel_id, value in dispatched:
        if isinstance(value, bytes):
            result.append((channel_id, "body", value))
        elif isinstance(value, framing.Heartbeat):
            result.append((channel_id, "heartbeat"))
        elif isinstance(value, framing.ContentHeader):
            encoded = bytearray()
            value.properties.encode(encoded)
            result.append((channel_id, "header", value.body_size, bytes(encoded)))
        else:
            result.append((channel_id, "method", type(value).__name__, bytes(value.encode())))
    return result


def _feed_in_chunks(stream, chunks):
    parser, received = _make_parser()
    for chunk in chunks:
        parser.feed(chunk)
    return _comparable(received)


class ModuleConstantsTests(unittest.TestCase):
    """The wire-level constants the connection handshake depends on."""

    def test_protocol_header_is_amqp_0_9_1_preamble(self):
        self.assertEqual(framing.PROTOCOL_HEADER, b"AMQP\x00\x00\x09\x01")

    def test_heartbeat_frame_is_exact_eight_byte_frame(self):
        self.assertEqual(framing.HEARTBEAT_FRAME, b"\x08\x00\x00\x00\x00\x00\x00\xce")

    def test_frame_overhead_is_header_plus_end_octet(self):
        self.assertEqual(framing.FRAME_OVERHEAD, 8)


class AppendFrameTests(unittest.TestCase):
    """append_* helpers emit frames the parser (and a real broker) can read back."""

    def test_append_frame_emits_header_payload_and_frame_end(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 5, b"abc")
        frame_type, channel_id, payload_size = struct.unpack_from(">BHI", out, 0)
        self.assertEqual(frame_type, spec.FRAME_BODY)
        self.assertEqual(channel_id, 5)
        self.assertEqual(payload_size, 3)
        self.assertEqual(bytes(out[7:10]), b"abc")
        self.assertEqual(out[-1], spec.FRAME_END)
        self.assertEqual(len(out), framing.FRAME_OVERHEAD + 3)

    def test_append_frame_output_parses_back_to_body_bytes(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 9, b"payload")
        parser, received = _make_parser()
        parser.feed(bytes(out))
        self.assertEqual(received, [(9, b"payload")])

    def test_append_frame_uses_the_byte_count_of_memoryview_payloads(self):
        payloads = (memoryview(array("I", [1, 2])), memoryview(b"abcdef")[::2])
        for payload in payloads:
            with self.subTest(payload=payload):
                out = bytearray()
                framing.append_frame(out, spec.FRAME_BODY, 9, payload)
                self.assertEqual(framing.PACK_FRAME_HEADER.unpack_from(out)[2], payload.nbytes)
                parser, received = _make_parser()
                parser.feed(bytes(out))
                self.assertEqual(received, [(9, payload.tobytes())])

    def test_a_released_memoryview_payload_raises_encode_error(self):
        out = bytearray(framing.HEARTBEAT_FRAME)
        payload = memoryview(b"abc")
        payload.release()
        with self.assertRaisesRegex(exception.EncodeError, "unavailable"):
            framing.append_frame(out, spec.FRAME_BODY, 1, payload)
        self.assertEqual(out, framing.HEARTBEAT_FRAME)

    def test_a_payload_that_is_the_output_buffer_is_framed_as_its_prior_content(self):
        out = bytearray(b"abc")
        framing.append_frame(out, spec.FRAME_BODY, 1, out)
        self.assertEqual(out, b"abc" + b"\x03\x00\x01\x00\x00\x00\x03" + b"abc" + b"\xce")

    def test_out_of_range_frame_fields_raise_encode_error_and_append_nothing(self):
        properties = spec.Basic.Properties()
        cases = [
            (append, (channel_id, *arguments))
            for channel_id in (-1, 2**16)
            for append, arguments in (
                (framing.append_method_frame, (spec.Tx.Select(),)),
                (framing.append_content_header_frame, (0, properties)),
                (framing.append_empty_content_header_frame, (0,)),
            )
        ]
        for body_size in (-1, 2**64):
            cases.append((framing.append_content_header_frame, (1, body_size, properties)))
            cases.append((framing.append_empty_content_header_frame, (1, body_size)))
        for frame_type, channel_id in ((2**8, 1), (spec.FRAME_BODY, -1), (spec.FRAME_BODY, 2**16)):
            cases.append((framing.append_frame, (frame_type, channel_id, b"abc")))
        for append, arguments in cases:
            with self.subTest(append=append.__name__, arguments=arguments):
                out = bytearray(framing.HEARTBEAT_FRAME)
                with self.assertRaisesRegex(exception.EncodeError, "outside its wire range"):
                    append(out, *arguments)
                self.assertEqual(out, framing.HEARTBEAT_FRAME)

    def test_append_method_frame_roundtrips_through_parser(self):
        method = factory.build(spec.Basic.Qos, prefetch_size=0, prefetch_count=5, global_=True)
        out = bytearray()
        framing.append_method_frame(out, 3, method)
        parser, received = _make_parser()
        parser.feed(bytes(out))
        self.assertEqual(len(received), 1)
        channel_id, decoded = received[0]
        self.assertEqual(channel_id, 3)
        self.assertIsInstance(decoded, spec.Basic.Qos)
        self.assertEqual(decoded, method)

    def test_a_method_payload_that_is_the_output_buffer_is_framed_as_its_prior_content(self):
        class Echo(spec.Method):
            def __init__(self, payload):
                self.payload = payload

            def encode(self):
                return self.payload

        out = bytearray(b"\x00\x14\x00\x28")
        prior = bytes(out)
        framing.append_method_frame(out, 3, Echo(out))
        expected = bytearray(prior)
        framing.append_frame(expected, spec.FRAME_METHOD, 3, prior)
        self.assertEqual(expected, out)

    def test_append_content_header_frame_emits_basic_class_with_zero_weight(self):
        out = bytearray()
        framing.append_content_header_frame(out, 1, 7, spec.Basic.Properties())
        payload = bytes(out[7:-1])
        self.assertEqual(payload[:2], b"\x00\x3c")
        self.assertEqual(payload[2:4], b"\x00\x00", "weight must be zero per AMQP 0-9-1")
        self.assertEqual(struct.unpack_from(">Q", payload, 4)[0], 7)

    def test_append_content_header_frame_roundtrips_properties(self):
        properties = spec.Basic.Properties(
            content_type="text/plain",
            delivery_mode=2,
            headers={"x-key": "value"},
            correlation_id="corr-1",
            timestamp=datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
        )
        out = bytearray()
        framing.append_content_header_frame(out, 4, 1024, properties)
        parser, received = _make_parser()
        parser.feed(bytes(out))
        self.assertEqual(len(received), 1)
        channel_id, decoded = received[0]
        self.assertEqual(channel_id, 4)
        self.assertIsInstance(decoded, framing.ContentHeader)
        self.assertEqual(decoded.body_size, 1024)
        self.assertEqual(decoded.properties, properties)

    def test_failed_content_header_encoding_preserves_the_output_buffer(self):
        out = bytearray(framing.HEARTBEAT_FRAME)
        properties = spec.Basic.Properties(content_type="x" * 256)
        with self.assertRaises(exception.EncodeError):
            framing.append_content_header_frame(out, 1, 0, properties)
        self.assertEqual(out, framing.HEARTBEAT_FRAME)

    def test_pinned_output_is_unchanged_when_the_header_cannot_be_appended(self):
        out = bytearray(framing.HEARTBEAT_FRAME)
        with memoryview(out), self.assertRaises(BufferError):
            framing.append_content_header_frame(out, 1, 0, spec.Basic.Properties())
        self.assertEqual(out, framing.HEARTBEAT_FRAME)

    def test_empty_content_header_matches_the_general_encoder_byte_for_byte(self):
        for body_size in (0, 1, 131_072, 2**64 - 1):
            with self.subTest(body_size=body_size):
                fast = bytearray()
                framing.append_empty_content_header_frame(fast, 9, body_size)
                general = bytearray()
                framing.append_content_header_frame(general, 9, body_size, spec.Basic.Properties())
                self.assertEqual(bytes(general), bytes(fast))
                self.assertEqual(22, len(fast), "the frame size is fixed by construction")

    def test_empty_content_header_parses_back_to_its_body_size(self):
        out = bytearray()
        framing.append_empty_content_header_frame(out, 2, 4096)
        parser, received = _make_parser()
        parser.feed(bytes(out))
        channel_id, decoded = received[0]
        self.assertEqual(2, channel_id)
        self.assertEqual(4096, decoded.body_size)
        self.assertEqual(spec.Basic.Properties(), decoded.properties)


class ContentHeaderTests(unittest.TestCase):
    def test_repr_shows_the_size_but_no_property_values(self):
        properties = spec.Basic.Properties(headers={"authorization": "example-credential"})
        self.assertEqual(
            "ContentHeader(body_size=5, properties=<redacted>)",
            repr(framing.ContentHeader(5, properties)),
        )


class FrameParserDispatchTests(unittest.TestCase):
    """Happy-path dispatch behaviour of FrameParser.feed."""

    def test_multiple_frames_in_one_feed_dispatch_in_order(self):
        method = factory.build(spec.Basic.Qos, prefetch_count=7)
        out = bytearray()
        framing.append_method_frame(out, 1, method)
        framing.append_frame(out, spec.FRAME_BODY, 1, b"hello")
        out += framing.HEARTBEAT_FRAME
        parser, received = _make_parser()
        parser.feed(bytes(out))
        self.assertEqual(len(received), 3)
        self.assertEqual(received[0], (1, method))
        self.assertEqual(received[1], (1, b"hello"))
        self.assertEqual(received[2][0], 0)
        self.assertIs(received[2][1], framing.HEARTBEAT)

    def test_frame_fed_byte_by_byte_dispatches_exactly_once(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 2, b"drip")
        parser, received = _make_parser()
        for index in range(len(out)):
            parser.feed(bytes(out[index : index + 1]))
            if index < len(out) - 1:
                self.assertEqual(received, [], f"dispatched early after byte {index}")
        self.assertEqual(received, [(2, b"drip")])

    def test_every_split_point_dispatches_the_same_frames(self):
        """A lossy link delivers the same bytes in arbitrary pieces.

        TCP repairs loss and reordering, so the parser always sees a correct byte
        stream -- but segmented wherever retransmission happened to land. Where the
        boundary falls must never change what comes out.
        """
        stream = _mixed_frame_stream()
        expected = _feed_in_chunks(stream, [stream])
        self.assertEqual(6, len(expected), "fixture should cover every frame type")
        for split in range(len(stream) + 1):
            with self.subTest(split=split):
                self.assertEqual(
                    expected, _feed_in_chunks(stream, [stream[:split], stream[split:]])
                )

    def test_a_byte_at_a_time_dispatches_the_same_frames(self):
        stream = _mixed_frame_stream()
        expected = _feed_in_chunks(stream, [stream])
        drip = [stream[index : index + 1] for index in range(len(stream))]
        self.assertEqual(expected, _feed_in_chunks(stream, drip))

    def test_random_segmentation_dispatches_the_same_frames(self):
        stream = _mixed_frame_stream()
        expected = _feed_in_chunks(stream, [stream])
        for seed in range(50):
            rng = random.Random(seed)
            chunks = []
            offset = 0
            while offset < len(stream):
                size = rng.randint(1, 17)
                chunks.append(stream[offset : offset + size])
                offset += size
            with self.subTest(seed=seed):
                self.assertEqual(expected, _feed_in_chunks(stream, chunks))

    def test_an_empty_feed_between_fragments_changes_nothing(self):
        stream = _mixed_frame_stream()
        expected = _feed_in_chunks(stream, [stream])
        midpoint = len(stream) // 2
        self.assertEqual(
            expected,
            _feed_in_chunks(stream, [b"", stream[:midpoint], b"", stream[midpoint:], b""]),
        )

    def test_partial_trailing_frame_stays_buffered_until_completed(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 1, b"first")
        second = bytearray()
        framing.append_frame(second, spec.FRAME_BODY, 1, b"second")
        parser, received = _make_parser()
        parser.feed(bytes(out) + bytes(second[:6]))
        self.assertEqual(received, [(1, b"first")])
        parser.feed(bytes(second[6:]))
        self.assertEqual(received, [(1, b"first"), (1, b"second")])

    def test_a_frame_completed_from_the_buffer_is_not_dispatched_again(self):
        first = bytearray()
        framing.append_frame(first, spec.FRAME_BODY, 1, b"one")
        second = bytearray()
        framing.append_frame(second, spec.FRAME_BODY, 2, b"two")
        parser, received = _make_parser()
        parser.feed(bytes(first[:4]))
        parser.feed(bytes(first[4:]))
        self.assertEqual(received, [(1, b"one")])
        parser.feed(bytes(second))
        self.assertEqual(received, [(1, b"one"), (2, b"two")])

    def test_a_frame_fed_in_pieces_has_its_header_parsed_on_arrival_and_completion(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 1, b"x" * 1000)
        parser, received = _make_parser()
        unpack = framing._UNPACK_FRAME_HEADER
        with patch.object(framing, "_UNPACK_FRAME_HEADER", wraps=unpack) as spy:
            for start in range(0, len(out), 100):
                parser.feed(bytes(out[start : start + 100]))
        self.assertEqual(received, [(1, b"x" * 1000)])
        self.assertEqual(spy.call_count, 2)

    def test_a_short_tail_after_a_completed_frame_dispatches_once_it_completes(self):
        large = bytearray()
        framing.append_frame(large, spec.FRAME_BODY, 1, b"x" * 100)
        small = framing.HEARTBEAT_FRAME
        parser, received = _make_parser()
        parser.feed(bytes(large[:10]))
        parser.feed(bytes(large[10:]) + small[:3])
        parser.feed(small[3:])
        self.assertEqual(received, [(1, b"x" * 100), (0, framing.HEARTBEAT)])

    def test_frames_after_a_failing_callback_wait_for_the_next_feed(self):
        stream = _mixed_frame_stream()
        failures = [RuntimeError("callback error")]
        received = []

        def dispatch(channel_id, frame):
            if failures:
                raise failures.pop()
            received.append((channel_id, frame))

        parser = framing.FrameParser(dispatch, _LARGE_FRAME_MAX)
        parser.feed(stream[:5])
        with self.assertRaisesRegex(RuntimeError, "callback error"):
            parser.feed(stream[5:])
        parser.feed(b"")
        self.assertEqual(_comparable(received), _feed_in_chunks(stream, [stream]))

    def test_callback_frame_error_retries_only_the_failed_frame_and_its_tail(self):
        stream = bytearray(framing.HEARTBEAT_FRAME)
        framing.append_frame(stream, spec.FRAME_BODY, 1, b"one")
        framing.append_frame(stream, spec.FRAME_BODY, 1, b"two")
        received = []
        failure = exception.FrameError("callback error")

        def dispatch(channel_id, frame):
            received.append(frame)
            if len(received) == 2:
                raise failure

        for split in (0, 10, 16):
            with self.subTest(split=split):
                received.clear()
                parser = framing.FrameParser(dispatch, _LARGE_FRAME_MAX)
                parser.feed(stream[:split])
                with self.assertRaises(exception.FrameError) as caught:
                    parser.feed(stream[split:])
                self.assertIs(caught.exception, failure)
                parser.feed(b"")
                self.assertEqual(received, [framing.HEARTBEAT, b"one", b"one", b"two"])

    def test_recursive_feed_is_rejected_without_replaying_the_current_frame(self):
        stream = bytearray()
        framing.append_frame(stream, spec.FRAME_BODY, 1, b"one")
        stream += framing.HEARTBEAT_FRAME
        received = []

        def dispatch(channel_id, frame):
            received.append(frame)
            if len(received) == 1:
                with self.assertRaisesRegex(RuntimeError, "reentrant"):
                    parser.feed(b"")

        for split in (0, 1, 8):
            with self.subTest(split=split):
                received.clear()
                parser = framing.FrameParser(dispatch, _LARGE_FRAME_MAX)
                parser.feed(stream[:split])
                parser.feed(stream[split:])
                parser.feed(framing.HEARTBEAT_FRAME)
                self.assertEqual(received, [b"one", framing.HEARTBEAT, framing.HEARTBEAT])

    def test_body_frame_dispatches_bytes_with_channel_id(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 7, b"\x00\x01binary\xff")
        parser, received = _make_parser()
        parser.feed(bytes(out))
        channel_id, body = received[0]
        self.assertEqual(channel_id, 7)
        self.assertIsInstance(body, bytes)
        self.assertEqual(body, b"\x00\x01binary\xff")

    def test_content_header_with_an_unused_property_flag_still_dispatches(self):
        payload = struct.pack(">HHQH", 60, 0, 5, 0x8002) + b"\x0atext/plain"
        out = bytearray()
        framing.append_frame(out, spec.FRAME_HEADER, 1, payload)
        parser, received = _make_parser()
        parser.feed(bytes(out))
        [(channel_id, header)] = received
        self.assertEqual(channel_id, 1)
        self.assertEqual(header.body_size, 5)
        self.assertEqual(header.properties, spec.Basic.Properties(content_type="text/plain"))

    def test_headers_nested_too_deep_keep_the_message_and_the_stream(self):
        headers = b"\x00\x00\x00\x00"
        for _ in range(1000):
            entry = b"\x01kF" + headers
            headers = encoding.PACK_LONG.pack(len(entry)) + entry
        # Flags: content_type, headers and correlation_id.
        payload = struct.pack(">HHQH", 60, 0, 3, 0xA400) + b"\x0atext/plain" + headers + b"\x02id"
        stream = bytearray()
        framing.append_frame(stream, spec.FRAME_HEADER, 1, payload)
        framing.append_frame(stream, spec.FRAME_BODY, 1, b"bad")
        framing.append_frame(stream, spec.FRAME_BODY, 1, b"next")

        parser, received = _make_parser()
        parser.feed(bytes(stream))

        header = received[0][1]
        self.assertEqual(3, header.body_size)
        self.assertEqual("text/plain", header.properties.content_type)
        self.assertEqual("id", header.properties.correlation_id)
        self.assertEqual(["k"], list(header.properties.headers))
        self.assertEqual([(1, b"bad"), (1, b"next")], received[1:])

    def test_empty_body_frame_dispatches_empty_bytes(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 1, b"")
        parser, received = _make_parser()
        parser.feed(bytes(out))
        self.assertEqual(received, [(1, b"")])

    def test_frame_size_limit_includes_the_header_and_end_marker(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 1, b"body")
        for limit in (0, len(out)):
            with self.subTest(limit=limit):
                parser, received = _make_parser(max_frame_size=limit)
                parser.feed(bytes(out))
                self.assertEqual(received, [(1, b"body")])

    def test_a_callback_can_update_the_limit_for_the_next_frame(self):
        out = bytearray(framing.HEARTBEAT_FRAME)
        framing.append_frame(out, spec.FRAME_BODY, 1, b"body")
        received = []

        def dispatch(channel_id, frame):
            received.append((channel_id, frame))
            parser.max_frame_size = 12

        parser = framing.FrameParser(dispatch, max_frame_size=framing.FRAME_OVERHEAD)
        parser.feed(bytes(out))
        self.assertEqual(received, [(0, framing.HEARTBEAT), (1, b"body")])

    def test_heartbeat_frame_dispatches_heartbeat_sentinel(self):
        parser, received = _make_parser()
        parser.feed(framing.HEARTBEAT_FRAME)
        self.assertEqual(len(received), 1)
        channel_id, value = received[0]
        self.assertEqual(channel_id, 0)
        self.assertIs(value, framing.HEARTBEAT)


class FrameParserErrorTests(unittest.TestCase):
    """Malformed input must raise; the parser is documented non-resynchronizable."""

    def test_wrong_frame_end_octet_raises_frame_error_naming_byte(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 1, b"abc")
        out[-1] = 0xAB
        parser, _received = _make_parser()
        with self.assertRaisesRegex(exception.FrameError, "0xAB"):
            parser.feed(bytes(out))

    def test_unknown_frame_type_is_rejected_from_its_header(self):
        header = framing.PACK_FRAME_HEADER.pack(9, 1, 3)
        parser, _received = _make_parser(max_frame_size=0)
        with self.assertRaisesRegex(exception.FrameError, "unknown frame type 9"):
            parser.feed(header)

    def test_total_size_over_max_frame_size_raises_frame_error(self):
        parser, _received = _make_parser(max_frame_size=16)
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 1, b"ninebytes")
        with self.assertRaisesRegex(exception.FrameError, "17 bytes exceeds"):
            parser.feed(bytes(out))

    def test_oversized_frame_is_rejected_before_its_payload_arrives(self):
        parser, _received = _make_parser(max_frame_size=16)
        header = framing.PACK_FRAME_HEADER.pack(spec.FRAME_BODY, 1, 9)
        parser.feed(header[:-1])
        with self.assertRaisesRegex(exception.FrameError, "17 bytes exceeds"):
            parser.feed(header[-1:])

    def test_rejected_frame_discards_buffered_bytes_and_following_input(self):
        oversized = bytearray()
        framing.append_frame(oversized, spec.FRAME_BODY, 1, b"x" * 131_072)
        bad_end = framing.HEARTBEAT_FRAME[:-1] + b"\x00"
        for frame, error in (
            (oversized, exception.FrameError),
            (bad_end, exception.FrameError),
            (framing.PROTOCOL_HEADER, exception.ProtocolVersionError),
        ):
            for split in (0, 1, 6, 7):
                with self.subTest(error=error, split=split, size=len(frame)):
                    parser, received = _make_parser(max_frame_size=4096)
                    with self.assertRaises(error):
                        parser.feed(frame[:split])
                        parser.feed(frame[split:] + framing.HEARTBEAT_FRAME)
                    self.assertEqual(received, [])
                    self.assertEqual(parser._buffer, b"")
                    self.assertEqual(parser._pending, 0)

    def test_a_rejected_stream_stays_rejected(self):
        bad_end = framing.HEARTBEAT_FRAME[:-1] + b"\x00"
        oversized = framing.PACK_FRAME_HEADER.pack(spec.FRAME_BODY, 1, 8192)
        for rejected in (bad_end, oversized, framing.PROTOCOL_HEADER):
            for split in (0, 1):
                with self.subTest(rejected=rejected, split=split):
                    parser, received = _make_parser(max_frame_size=4096)
                    with self.assertRaises(exception.ProtocolError):
                        parser.feed(rejected[:split])
                        parser.feed(rejected[split:])
                    for data in (framing.HEARTBEAT_FRAME, b""):
                        with self.assertRaisesRegex(exception.FrameError, "already rejected"):
                            parser.feed(data)
                    self.assertEqual(received, [])
                    self.assertEqual(parser._buffer, b"")

    def test_an_interrupted_decode_loses_no_frames(self):
        stream = _mixed_frame_stream()
        expected = _feed_in_chunks(stream, [stream])
        for interruption in (KeyboardInterrupt, MemoryError, RecursionError):
            for split in (0, 5, 40):
                with self.subTest(interruption=interruption, split=split):
                    parser, received = _make_parser()
                    with (
                        patch.object(framing, "_decode_content_header", side_effect=interruption),
                        self.assertRaises(interruption),
                    ):
                        parser.feed(stream[:split])
                        parser.feed(stream[split:])
                    parser.feed(b"")
                    self.assertEqual(_comparable(received), expected)

    def test_an_interrupted_decode_of_buffered_frames_repeats_none(self):
        stream = _mixed_frame_stream()
        received = []
        failures = [ValueError("callback error")]

        def dispatch(channel_id, value):
            if failures:
                raise failures.pop()
            received.append((channel_id, value))

        parser = framing.FrameParser(dispatch, _LARGE_FRAME_MAX)
        with self.assertRaises(ValueError):
            parser.feed(stream)
        with (
            patch.object(framing, "_decode_content_header", side_effect=KeyboardInterrupt),
            self.assertRaises(KeyboardInterrupt),
        ):
            parser.feed(b"")
        parser.feed(b"")
        self.assertEqual(_comparable(received), _feed_in_chunks(stream, [stream]))

    def test_lowering_the_limit_rejects_a_pending_frame_before_buffering_more(self):
        parser, received = _make_parser(max_frame_size=0)
        parser.feed(framing.PACK_FRAME_HEADER.pack(spec.FRAME_BODY, 1, 8192))
        parser.max_frame_size = 4096
        with self.assertRaisesRegex(exception.FrameError, "8200 bytes exceeds"):
            parser.feed(b"x")
        with self.assertRaisesRegex(exception.FrameError, "already rejected"):
            parser.feed(framing.HEARTBEAT_FRAME)
        self.assertEqual(received, [])
        self.assertEqual(parser._buffer, b"")
        self.assertEqual(parser._pending, 0)

    def test_a_lowered_limit_still_rejects_a_frame_waiting_for_its_payload(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 1, b"x" * 100)
        parser, received = _make_parser()
        parser.feed(bytes(out[:50]))
        parser.max_frame_size = 64
        with self.assertRaisesRegex(exception.FrameError, "108 bytes exceeds"):
            parser.feed(bytes(out[50:]))
        self.assertEqual(received, [])

    def test_malformed_heartbeats_are_rejected_from_their_headers(self):
        for channel_id, payload_size in ((1, 0), (0, 1)):
            with self.subTest(channel_id=channel_id, payload_size=payload_size):
                header = framing.PACK_FRAME_HEADER.pack(
                    spec.FRAME_HEARTBEAT, channel_id, payload_size
                )
                parser, received = _make_parser()
                with self.assertRaisesRegex(exception.FrameError, "heartbeat requires"):
                    parser.feed(header)
                self.assertEqual(received, [])

    def test_content_frames_on_channel_zero_are_rejected_from_their_headers(self):
        for frame_type in (spec.FRAME_HEADER, spec.FRAME_BODY):
            with self.subTest(frame_type=frame_type):
                header = framing.PACK_FRAME_HEADER.pack(frame_type, 0, 14)
                parser, received = _make_parser()
                with self.assertRaisesRegex(exception.FrameError, "nonzero channel"):
                    parser.feed(header)
                self.assertEqual(received, [])

    def test_method_channels_must_match_the_method_class(self):
        for method, valid, invalid in (
            (spec.Connection.CloseOk(), 0, 2),
            (spec.Channel.OpenOk(), 1, 0),
            (spec.Basic.Ack(delivery_tag=1, multiple=False), 65535, 0),
        ):
            with self.subTest(method=method.name):
                stream = bytearray()
                framing.append_method_frame(stream, valid, method)
                framing.append_frame(stream, spec.FRAME_METHOD, invalid, method.encode())
                parser, received = _make_parser()
                parser.feed(stream[:-1])
                with self.assertRaisesRegex(exception.FrameError, "channel"):
                    parser.feed(stream[-1:])
                self.assertEqual(received, [(valid, method)])
                self.assertEqual(parser._buffer, b"")
                self.assertEqual(parser._pending, 0)

    def test_nonzero_content_header_weight_raises_frame_error(self):
        out = bytearray()
        framing.append_content_header_frame(out, 1, 3, spec.Basic.Properties())
        out[9:11] = b"\x00\x01"  # weight
        parser, received = _make_parser()
        with self.assertRaisesRegex(exception.FrameError, "weight must be zero"):
            parser.feed(bytes(out))
        self.assertEqual(received, [])

    def test_bytes_after_the_content_properties_raise_frame_error(self):
        for property_flags in (0, 0x0002):
            with self.subTest(property_flags=property_flags):
                payload = struct.pack(">HHQH", 60, 0, 3, property_flags) + b"\x00"
                out = bytearray()
                framing.append_frame(out, spec.FRAME_HEADER, 1, payload)
                parser, received = _make_parser()
                with self.assertRaisesRegex(exception.FrameError, "do not match the frame payload"):
                    parser.feed(bytes(out))
                self.assertEqual(received, [])

    def test_low_level_decoder_errors_are_reported_as_frame_errors(self):
        out = bytearray()
        framing.append_method_frame(out, 1, spec.Channel.CloseOk())
        parser, received = _make_parser()
        with (
            patch.object(framing, "_decode_method", side_effect=struct.error("incomplete field")),
            self.assertRaisesRegex(exception.FrameError, "truncated payload"),
        ):
            parser.feed(bytes(out))
        self.assertEqual(received, [])

    def test_low_level_callback_errors_propagate(self):
        def dispatch(channel_id, frame):
            raise IndexError("callback error")

        out = bytearray()
        framing.append_method_frame(out, 1, spec.Channel.CloseOk())
        parser = framing.FrameParser(dispatch, max_frame_size=_LARGE_FRAME_MAX)
        with self.assertRaisesRegex(IndexError, "callback error"):
            parser.feed(bytes(out))

    def test_server_amqp_preamble_raises_protocol_version_error(self):
        parser, _received = _make_parser()
        with self.assertRaisesRegex(exception.ProtocolVersionError, r"0\.9-1"):
            parser.feed(b"AMQP\x00\x00\x09\x01")

    def test_protocol_header_split_across_feeds_is_buffered_then_rejected(self):
        header = framing.PROTOCOL_HEADER
        for split in range(1, len(header)):
            with self.subTest(split=split):
                parser, received = _make_parser()
                parser.feed(header[:split])
                self.assertEqual(received, [])
                with self.assertRaisesRegex(exception.ProtocolVersionError, r"0\.9-1"):
                    parser.feed(header[split:])

    def test_memoryview_input_parses_frames_and_detects_the_protocol_header(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_BODY, 1, b"body")
        for format_code in ("B", "b", "H"):
            with memoryview(out).cast(format_code) as view:
                for split in (len(view), 3):
                    with self.subTest(format_code=format_code, split=split):
                        parser, received = _make_parser()
                        with view[:split] as prefix, view[split:] as suffix:
                            parser.feed(prefix)
                            parser.feed(suffix)
                        self.assertEqual(received, [(1, b"body")])
        for split in (len(framing.PROTOCOL_HEADER), 7):
            with self.subTest(source="protocol header", split=split):
                parser, received = _make_parser()
                header = memoryview(framing.PROTOCOL_HEADER)
                with self.assertRaises(exception.ProtocolVersionError):
                    parser.feed(header[:split])
                    parser.feed(header[split:])
                self.assertEqual(received, [])

    def test_multidimensional_memoryview_input_parses_a_frame(self):
        parser, received = _make_parser()
        with memoryview(framing.HEARTBEAT_FRAME).cast("B", shape=(2, 4)) as view:
            parser.feed(view)
        self.assertEqual(received, [(0, framing.HEARTBEAT)])

    def test_empty_multidimensional_memoryview_between_fragments(self):
        parser, received = _make_parser()
        parser.feed(framing.HEARTBEAT_FRAME[:3])
        empty_rows = (c_ubyte * 0) * 2
        with memoryview(empty_rows()) as view:
            parser.feed(view)
        self.assertEqual(received, [])
        parser.feed(framing.HEARTBEAT_FRAME[3:])
        self.assertEqual(received, [(0, framing.HEARTBEAT)])

    def test_leading_a_that_is_not_the_amqp_name_is_parsed_as_a_frame(self):
        parser, _received = _make_parser()
        with self.assertRaisesRegex(exception.FrameError, "unknown frame type 65"):
            parser.feed(b"AMQ\x00\x00\x00\x00\xce")

    def test_unknown_method_index_raises_frame_error(self):
        out = bytearray()
        framing.append_frame(out, spec.FRAME_METHOD, 1, b"\x00\x3c\x03\xe7")
        parser, _received = _make_parser()
        with self.assertRaisesRegex(exception.FrameError, "unknown method"):
            parser.feed(bytes(out))

    def test_content_header_for_non_basic_class_raises_frame_error(self):
        payload = b"\x00\x32\x00\x00" + struct.pack(">Q", 10) + b"\x00\x00"
        out = bytearray()
        framing.append_frame(out, spec.FRAME_HEADER, 1, payload)
        parser, _received = _make_parser()
        with self.assertRaisesRegex(exception.FrameError, "class 50"):
            parser.feed(bytes(out))


if __name__ == "__main__":
    unittest.main()
