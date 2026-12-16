# A simple HTTP server implemented using h11 and Trio:
#   http://trio.readthedocs.io/en/latest/index.html
#
#   S3 Mock server logic starts from handle_mock_s3_request

from dataclasses import dataclass
import json
from itertools import count
from urllib.parse import parse_qs, urlparse
import os
from typing import Optional, List, Tuple
from enum import Enum

import trio

import h11

MAX_RECV = 2**16
TIMEOUT = 120  # this must be higher than any response's "delay" setting

VERBOSE = False

# The server is shared by every test process at once (ctest -j), so no state may be global to the
# server. State that has to outlive one HTTP request -- such as how many times a request has been
# attempted, when the retry lands on a new connection -- is keyed by the meta request it belongs to.
# The tester tags every message it builds for the mock server with this header, carrying a UUID that
# is unique per meta request. A retry resends the same message, so every attempt carries the same id.
MOCK_REQUEST_ID_HEADER = "x-mock-request-id"

# Attempts seen per meta request on /get_object_checksum_retry, keyed by MOCK_REQUEST_ID_HEADER.
# Never pruned: the entry must survive for every retry of the request, and there is one small entry
# per run of that test, so growth over the server's lifetime is negligible.
CHECKSUM_RETRY_ATTEMPTS = {}

# Attempts seen per part on the /get_object_hedging_slow_part*, /upload_part_hedging_slow_part*, and
# /put_object_hedging_slow_put* routes, keyed by MOCK_REQUEST_ID_HEADER and the part. Never pruned, for the same reason as CHECKSUM_RETRY_ATTEMPTS.
HEDGING_ATTEMPTS = {}


base_dir = os.path.dirname(os.path.realpath(__file__))


class S3Opts(Enum):
    CreateMultipartUpload = 1
    CompleteMultipartUpload = 2
    UploadPart = 3
    AbortMultipartUpload = 4
    GetObject = 5
    ListParts = 6
    CreateSession = 7


@dataclass
class Response:
    status_code: int
    delay: int
    headers: any
    data: str
    chunked: bool
    head_request: bool


@dataclass
class ResponseConfig:
    path: str
    request: Optional[object] = None  # Add request as a field
    disconnect_after_headers: bool = False
    generate_body_size: Optional[int] = None
    # Object offset the generated body starts at. When set, each byte encodes its own
    # position in the object rather than being filler, so a part written to the wrong
    # offset is detectable -- filler bytes would compare equal wherever they landed.
    generate_body_offset: Optional[int] = None
    json_path: Optional[str] = None
    forced_throttle: bool = False
    force_retry: bool = False
    should_skip_wait: bool = False
    request_headers: Optional[List[Tuple[bytes, bytes]]] = None

    def __post_init__(self):
        """Called automatically after the dataclass __init__"""
        if self.request is not None:
            self.request_headers = self.request.headers
            if get_request_header_value(self.request, "before_finish") is not None:
                self.should_skip_wait = True
            if get_request_header_value(self.request, "force_throttle") is not None:
                self.forced_throttle = True

    def _resolve_file_path(self, wrapper, request_type):
        if self.json_path is None:
            if self.forced_throttle:
                # force the throttle to happen, for triggering retries.
                response_file = os.path.join(
                    base_dir, request_type.name, f"throttle.json")
                self.json_path = response_file
                return
            response_file = os.path.join(
                base_dir, request_type.name, f"{self.path[1:]}.json")
            if os.path.exists(response_file) == False:
                wrapper.info(
                    response_file, "not exist, using the default response")
                response_file = os.path.join(
                    base_dir, request_type.name, f"default.json")
            self.json_path = response_file

    def resolve_response(self, wrapper, request_type, chunked=False, head_request=False):
        self._resolve_file_path(wrapper, request_type)
        wrapper.info("resolving response from json file: ", self.json_path,
                     ".\n generate_body_size: ", self.generate_body_size)
        with open(self.json_path, 'r') as f:
            data = json.load(f)
        headers = wrapper.basic_headers()

        # If request_headers is present, validate that the request contains all required headers
        if 'request_headers' in data:
            for header in data['request_headers']:
                header_bytes = header.encode('utf-8')
                if not any(header_bytes == h[0] for h in self.request_headers):
                    response = Response(status_code=500, delay=0, headers=headers,
                                        data=json.dumps({'error': f"Missing required header: {header}"}), chunked=chunked, head_request=head_request)
                    return response

        # if response has delay, then sleep before sending it
        delay = data.get('delay', 0)
        status_code = data['status']
        if self.generate_body_size is not None and self.generate_body_offset is not None:
            # Position-derived body: byte at object offset o is chr(32 + o % 90). The modulus is
            # not a divisor of any part size in use, so consecutive parts start at different
            # phases and a part landing at the wrong offset does not compare equal. Values stay
            # in printable ASCII so the body remains a single-byte-per-char str like the filler
            # path below.
            start = self.generate_body_offset
            body = "".join(chr(32 + (start + i) % 90) for i in range(self.generate_body_size))
        elif self.generate_body_size is not None:
            # generate body with a specific size instead
            body = "a" * self.generate_body_size
        else:
            body = "\n".join(data['body'])

        content_length_set = False
        for header in data['headers'].items():
            header_value = str(header[1])
            if "<request-range>" in header_value and self.request_headers is not None:
                # Build the range part of a Content-Range header from the request's Range
                # header ("bytes=A-B" -> "bytes A-B"), so one response file can serve
                # correct Content-Range headers for every part.
                for h in self.request_headers:
                    if h[0].lower() == b"range":
                        request_range = h[1].decode("utf-8").split("=")[1]
                        header_value = header_value.replace(
                            "<request-range>", "bytes " + request_range)
                        break
            headers.append((header[0], header_value))
            if header[0].lower() == "content-length":
                content_length_set = True

        if chunked:
            headers.append(('Transfer-Encoding', "chunked"))
        else:
            if self.force_retry:
                # Use a long `content-length` header to trigger error when we try to send EOM.
                # so that the server will close connection after we send the header.
                headers.append(("Content-Length", str(123456)))
            elif content_length_set is False:
                headers.append(("Content-Length", str(len(body))))

        response = Response(status_code=status_code, delay=delay, headers=headers,
                            data=body, chunked=chunked, head_request=head_request)

        return response


class TrioHTTPWrapper:
    _next_id = count()

    def __init__(self, stream):
        self.stream = stream
        self.conn = h11.Connection(h11.SERVER)
        # A unique id for this connection, to include in debugging output
        # (useful for understanding what's going on if there are multiple
        # simultaneous clients).
        self._obj_id = next(TrioHTTPWrapper._next_id)

    async def send(self, event):
        assert type(event) is not h11.ConnectionClosed
        data = self.conn.send(event)
        try:
            await self.stream.send_all(data)
        except BaseException:
            # If send_all raises an exception (especially trio.Cancelled),
            # we have no choice but to give it up.
            self.conn.send_failed()
            raise

    async def _read_from_peer(self):
        if self.conn.they_are_waiting_for_100_continue:
            self.info("Sending 100 Continue")
            go_ahead = h11.InformationalResponseConfig(
                status_code=100, headers=self.basic_headers()
            )
            await self.send(go_ahead)
        try:
            data = await self.stream.receive_some(MAX_RECV)
        except ConnectionError:
            # They've stopped listening. Not much we can do about it here.
            data = b""
        self.conn.receive_data(data)

    async def next_event(self):
        while True:
            event = self.conn.next_event()
            if event is h11.NEED_DATA:
                await self._read_from_peer()
                continue
            return event

    async def shutdown_and_clean_up(self):
        try:
            await self.stream.send_eof()
        except trio.BrokenResourceError:
            return

        with trio.move_on_after(TIMEOUT):
            try:
                while True:
                    # Attempt to read until EOF
                    got = await self.stream.receive_some(MAX_RECV)
                    if not got:
                        break
            except trio.BrokenResourceError:
                pass
            finally:
                await self.stream.aclose()

    def basic_headers(self):
        # HTTP requires these headers in all responses (client would do
        # something different here)
        return [
            ("Server", "mock_s3_server"),
        ]

    def info(self, *args):
        # Little debugging method
        if VERBOSE:
            print("{}:".format(self._obj_id), *args)


################################################################
# Server main loop
################################################################


async def send_simple_response(wrapper, status_code, content_type, body):
    wrapper.info("Sending", status_code, "response with", len(body), "bytes")
    headers = wrapper.basic_headers()
    headers.append(("Content-Type", content_type))
    headers.append(("Content-Length", str(len(body))))
    res = h11.Response(status_code=status_code, headers=headers)
    await wrapper.send(res)
    await wrapper.send(h11.Data(data=body))
    await wrapper.send(h11.EndOfMessage())


async def maybe_send_error_response(wrapper, exc):
    if wrapper.conn.our_state not in {h11.IDLE, h11.SEND_RESPONSE}:
        wrapper.info("...but I can't, because our state is",
                     wrapper.conn.our_state)
        return
    try:
        if isinstance(exc, h11.RemoteProtocolError):
            status_code = exc.error_status_hint
        elif isinstance(exc, trio.TooSlowError):
            status_code = 408  # Request Timeout
        else:
            status_code = 500
        body = str(exc).encode("utf-8")
        await send_simple_response(
            wrapper, status_code, "text/plain; charset=utf-8", body
        )
    except Exception as exc:
        wrapper.info("error while sending error response:", exc)


async def http_serve(stream):
    wrapper = TrioHTTPWrapper(stream)
    wrapper.info("Got new connection")
    while True:
        assert wrapper.conn.states == {
            h11.CLIENT: h11.IDLE, h11.SERVER: h11.IDLE}

        try:
            with trio.fail_after(TIMEOUT):
                wrapper.info("Server main loop waiting for request")
                event = await wrapper.next_event()
                wrapper.info("Server main loop got event:", event)
                if type(event) is h11.Request:
                    await handle_mock_s3_request(wrapper, event)
        except Exception as exc:
            wrapper.info("Error during response handler: {!r}".format(exc))
            await maybe_send_error_response(wrapper, exc)

        if wrapper.conn.our_state is h11.MUST_CLOSE:
            wrapper.info("connection is not reusable, so shutting down")
            await wrapper.shutdown_and_clean_up()
            return
        else:
            try:
                wrapper.info("trying to re-use connection")
                wrapper.conn.start_next_cycle()
            except h11.ProtocolError:
                states = wrapper.conn.states
                wrapper.info("unexpected state", states, "-- bailing out")
                await maybe_send_error_response(
                    wrapper, RuntimeError("unexpected state {}".format(states))
                )
                await wrapper.shutdown_and_clean_up()
                return


################################################################
# Actual response handlers
################################################################

# Helper function
async def send_response(wrapper, response):
    if response.delay > 0:
        assert response.delay < TIMEOUT
        await trio.sleep(response.delay)

    wrapper.info("Sending", response.status_code,
                 "response with", len(response.data), "bytes")

    res = h11.Response(status_code=response.status_code,
                       headers=response.headers)
    try:
        await wrapper.send(res)
    except Exception as e:
        print(e)
    if not response.head_request:
        if response.chunked:
            await wrapper.send(h11.Data(data=b"%X\r\n%s\r\n" % (len(response.data), response.data.encode())))
        else:
            await wrapper.send(h11.Data(data=response.data.encode()))
    await wrapper.send(h11.EndOfMessage())

    res = h11.Response(status_code=response.status_code,
                       headers=response.headers)


async def send_simple_response(wrapper, status_code, content_type, body):
    wrapper.info("Sending", status_code, "response with", len(body), "bytes")
    headers = wrapper.basic_headers()
    headers.append(("Content-Type", content_type))
    headers.append(("Content-Length", str(len(body))))
    res = h11.Response(status_code=status_code, headers=headers)
    await wrapper.send(res)
    await wrapper.send(h11.Data(data=body))
    await wrapper.send(h11.EndOfMessage())


async def send_response_from_json(wrapper, response_json_path, chunked=False, generate_body=False, generate_body_size=0, head_request=False):
    wrapper.info("sending response from json file: ", response_json_path,
                 ".\n generate_body: ", generate_body, "generate_body_size: ", generate_body_size)
    with open(response_json_path, 'r') as f:
        data = json.load(f)
    # if response has delay, then sleep before sending it
    delay = data.get('delay', 0)
    if delay > 0:
        assert delay < TIMEOUT
        await trio.sleep(delay)

    status_code = data['status']
    if generate_body:
        # generate body with a specific size instead
        body = "a" * generate_body_size
    else:
        body = "\n".join(data['body'])
    wrapper.info("Sending", status_code,
                 "response with", len(body), "bytes")

    headers = wrapper.basic_headers()
    for header in data['headers'].items():
        headers.append((header[0], header[1]))

    if chunked:
        headers.append(('Transfer-Encoding', "chunked"))
        res = h11.Response(status_code=status_code, headers=headers)
        await wrapper.send(res)
        await wrapper.send(h11.Data(data=b"%X\r\n%s\r\n" % (len(body), body.encode())))
    else:
        headers.append(("Content-Length", str(len(body))))
        res = h11.Response(status_code=status_code, headers=headers)
        await wrapper.send(res)
        if head_request:
            await wrapper.send(h11.EndOfMessage())
            return
        await wrapper.send(h11.Data(data=body.encode()))

    await wrapper.send(h11.EndOfMessage())


async def send_mock_s3_response(wrapper, request_type, path, generate_body=False, generate_body_size=0, head_request=False):
    response_file = os.path.join(
        base_dir, request_type.name, f"{path[1:]}.json")
    if os.path.exists(response_file) == False:
        wrapper.info(response_file, "not exist, using the default response")
        response_file = os.path.join(
            base_dir, request_type.name, f"default.json")
    await send_response_from_json(wrapper, response_file, generate_body=generate_body, generate_body_size=generate_body_size, head_request=head_request)


def get_request_header_value(request, header_name):
    for header in request.headers:
        if header[0].decode("utf-8").lower() == header_name.lower():
            return header[1].decode("utf-8")
    return None


def handle_get_object_modified(start_range, end_range, request):
    data_length = end_range - start_range

    if start_range == 0:
        return ResponseConfig("/get_object_modified_first_part", generate_body_size=data_length)
    else:
        # Check the request header to make sure "If-Match" is set
        etag = get_request_header_value(request, "if-match")
        # fetch Etag from the first_part response file
        response_file = os.path.join(
            base_dir, S3Opts.GetObject.name, f"get_object_modified_first_part.json")
        with open(response_file, 'r') as f:
            data = json.load(f)
            if data['headers']['ETag'] == etag:
                return ResponseConfig("/get_object_modified_success")
            return ResponseConfig("/get_object_modified_failure")


def handle_get_object(wrapper, request, parsed_path, head_request=False):
    response_config = ResponseConfig(parsed_path.path)
    if parsed_path.path == "/get_object_checksum_retry" and not head_request:
        # Fail only the first attempt of this meta request, so its retry is what reaches the checksum
        # validation. Keyed by request id: a counter shared across requests would be reset or advanced
        # by other tests running against the server at the same time.
        request_id = get_request_header_value(request, MOCK_REQUEST_ID_HEADER)
        if request_id is None:
            raise ValueError(
                f"{parsed_path.path} needs the {MOCK_REQUEST_ID_HEADER} header to count attempts")
        attempts = CHECKSUM_RETRY_ATTEMPTS.get(request_id, 0) + 1
        CHECKSUM_RETRY_ATTEMPTS[request_id] = attempts

        if attempts == 1:
            wrapper.info("Force retry on the request")
            response_config.force_retry = True

    if (parsed_path.path == "/get_object_invalid_response_missing_content_range" or
        parsed_path.path == "/get_object_invalid_response_missing_etags" or
            parsed_path.path == "/get_object_long_error"):
        # Don't generate the body for those requests
        return response_config

    if parsed_path.path == "/get_object_checksum_suffix_range" and head_request:
        # The HEAD copies the original request's headers, so it carries the suffix range
        # ("bytes=-1024") that the range parsing below cannot make sense of. Answer it first,
        # from a response file that spells its Content-Range out.
        return ResponseConfig("/get_object_checksum_suffix_range_head", request=request)

    if parsed_path.path == "/get_object_empty_object":
        # Zero-byte object, answered the way S3 does: a ranged GET is refused with InvalidRange, so the
        # client retries with partNumber=1, which succeeds with an empty body.
        if get_request_header_value(request, "range"):
            return ResponseConfig("/get_object_empty_object_range", request=request)
        return ResponseConfig("/get_object_empty_object", request=request)

    body_range_value = get_request_header_value(request, "range")

    if body_range_value:
        body_range = body_range_value.split("=")[1]
        start_range = int(body_range.split("-")[0])
        end_range = int(body_range.split("-")[1])
    else:
        # default length is 65535
        start_range = 0
        end_range = 65535

    # Range is inclusive, the length is end - start + 1
    data_length = end_range - start_range + 1

    if parsed_path.path == "/get_object_modified":
        return handle_get_object_modified(start_range, end_range, request)

    if parsed_path.path == "/get_object_checksum_single_part":
        # 64 KiB object that downloads as a single part, where the part response carries the
        # whole-object CRC32 as its own checksum header (correct value, so per-part validation
        # passes). Exercises a part being both validated against its own header and folded into
        # the whole-object checksum.
        if head_request:
            return ResponseConfig("/get_object_checksum_single_part_head", request=request)
        response_config = ResponseConfig("/get_object_checksum_single_part", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path == "/get_object_parallel_write_empty_part":
        # 256 KiB object in 4 x 64 KiB parts, where part 2 comes back with an EMPTY body while its
        # Content-Range still claims the full 64 KiB range. Nothing validates body length against
        # Content-Range, so the part reaches delivery as a zero-length one -- which is the only way to
        # reach the zero-length branch of the delivery loop, since a zero-byte OBJECT has no later part
        # whose accounting could reveal whether the empty one advanced the contiguous prefix.
        if start_range == 65536:
            return ResponseConfig("/get_object_parallel_write_empty_part", request=request)
        response_config = ResponseConfig("/get_object_parallel_write_normal_part", request=request)
        response_config.generate_body_size = data_length
        response_config.generate_body_offset = start_range
        return response_config

    if parsed_path.path == "/get_object_checksum_noncombinable":
        # Same 256 KiB object, but the HEAD advertises a whole-object SHA256 instead of a CRC32.
        # SHA256 cannot be combined from per-part digests, so the only way to verify it is to hash the
        # body in object order -- which is what forces delivery back onto the ordered path even when
        # out-of-order delivery was asked for. Part responses carry no checksum header, as with the
        # combinable route.
        if head_request:
            return ResponseConfig("/get_object_checksum_noncombinable_head", request=request)
        response_config = ResponseConfig("/get_object_checksum_combine_part", request=request)
    if parsed_path.path == "/get_object_checksum_per_part_header":
        # 256 KiB object of repeated 'a' where every part response carries the CRC32 of its own
        # 64 KiB of body, the way S3 answers a range that lines up with an uploaded part. No
        # single response here describes the whole object.
        response_config = ResponseConfig("/get_object_checksum_per_part_header", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path == "/get_object_checksum_mp_parts_count":
        # 64 KiB object stored as a multipart upload with a full object checksum: a plain GET returns the
        # whole object, its CRC32, and x-amz-mp-parts-count. The checksum covers exactly the bytes returned,
        # even though the parts count says the object was assembled from several parts.
        response_config = ResponseConfig("/get_object_checksum_mp_parts_count", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path == "/get_object_checksum_suffix_range":
        # 64 KiB object whose whole-object CRC32 is advertised on the HEAD response (see above).
        # The part responses carry no checksum header, since they only cover the requested suffix.
        response_config = ResponseConfig("/get_object_checksum_suffix_range_part", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path in ("/get_object_checksum_combine", "/get_object_checksum_combine_out_of_order"):
        # 256 KiB object of repeated 'a'. The whole-object CRC32 is advertised on the HEAD response only,
        # the way real S3 does for a single-part upload: ranged part responses carry no checksum header.
        # Validation can therefore only succeed by combining the per-part CRCs.
        if head_request:
            return ResponseConfig("/get_object_checksum_combine_head", request=request)
        if parsed_path.path == "/get_object_checksum_combine_out_of_order" and start_range == 65536:
            # Delay part 2 so parts 3 and 4 complete first and have to wait their turn to combine.
            response_config = ResponseConfig("/get_object_checksum_combine_slow_part", request=request)
        else:
            response_config = ResponseConfig("/get_object_checksum_combine_part", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path == "/get_object_parallel_write":
        # 200000 byte object served in 64 KiB parts: 3 full parts plus a 3392 byte tail, so the
        # last part is unaligned. Body bytes encode their own object offset, which is what lets a
        # test detect a part written to the wrong offset rather than only a wrong total size.
        response_config = ResponseConfig("/get_object_parallel_write", request=request)
        response_config.generate_body_size = data_length
        response_config.generate_body_offset = start_range
        return response_config

    if parsed_path.path == "/get_object_parallel_write_aligned":
        # 256 KiB object served in four aligned 64 KiB parts, no delay. Every part's file offset is
        # page-aligned, so O_DIRECT is used for all of them and the fallback counter stays at 0 --
        # which is what lets a test assert direct I/O was really used rather than silently replaced
        # by buffered writes. Bodies encode their own object offset, so a part landing at the wrong
        # file offset is caught. Used by the recv_file_option and ranged-GET offset tests: the same
        # object shape works for CREATE_OR_REPLACE, CREATE_OR_APPEND, WRITE_TO_POSITION and for a
        # ranged GET, because a ranged GET's part boundaries are relative to the range start.
        response_config = ResponseConfig("/get_object_parallel_write_normal_part", request=request)
        response_config.generate_body_size = data_length
        response_config.generate_body_offset = start_range
        return response_config

    if parsed_path.path == "/get_object_parallel_write_delay_part":
        # 256 KiB object served in 64 KiB parts (4 parts), with the part at offset 65536 (part 2)
        # delayed so parts 3 and 4 are written to the file while part 2 is still in flight. That
        # makes part 2 the last portion written, which is only possible if writes are not ordered
        # by offset. Bodies encode their own object offset so a part landing at the wrong offset is
        # still caught. The delay is short because this route runs to completion, unlike the 30s
        # /get_object_pause_delay_part_positional whose test pauses before the delay elapses.
        if start_range == 65536:
            response_config = ResponseConfig("/get_object_parallel_write_delayed_part", request=request)
        else:
            response_config = ResponseConfig("/get_object_parallel_write_normal_part", request=request)
        response_config.generate_body_size = data_length
        response_config.generate_body_offset = start_range
        return response_config

    if parsed_path.path == "/get_object_pause_delay_part_positional":
        # Same 256 KiB / 4 part shape and the same part-2 delay as /get_object_pause_delay_part, but
        # the bodies encode their own object offset. A test pausing mid-download can then tell which
        # parts reached disk and at which offsets, rather than only how many bytes arrived.
        if start_range == 65536:
            response_config = ResponseConfig("/get_object_pause_delayed_part", request=request)
        else:
            response_config = ResponseConfig("/get_object_pause_normal_part", request=request)
        response_config.generate_body_size = data_length
        response_config.generate_body_offset = start_range
        return response_config

    if parsed_path.path == "/get_object_pause_delay_part":
        # 256 KiB object served in 64 KiB parts (4 parts). The part at offset 65536
        # (part 2) is delayed so the test can pause while parts 1, 3, 4 have completed.
        if start_range == 65536:
            response_config = ResponseConfig("/get_object_pause_delayed_part", request=request)
        else:
            response_config = ResponseConfig("/get_object_pause_normal_part", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path == "/get_object_pause_delay_part_3":
        # Same 256 KiB object, but part 3 (offset 131072) is delayed: parts 1 and 2
        # deliver sequentially, so a pause produces a gap-free 2-part token.
        if start_range == 131072:
            response_config = ResponseConfig("/get_object_pause_delayed_part", request=request)
        else:
            response_config = ResponseConfig("/get_object_pause_normal_part", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path == "/get_object_pause_delay_first_part":
        # Same 256 KiB object with the discovery part (offset 0) delayed, so a pause
        # issued right after the request starts always lands before size discovery.
        if start_range == 0:
            response_config = ResponseConfig("/get_object_pause_delayed_part", request=request)
        else:
            response_config = ResponseConfig("/get_object_pause_normal_part", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path in ("/get_object_hedging_slow_part", "/get_object_hedging_slow_part_twice"):
        # Same 256 KiB object in 64 KiB parts. Part 2 (offset 65536) answers its first attempt late, so that GET
        # hedging cancels it and sends it again. The "_twice" route also answers the second attempt late, to show
        # that the client hedges a part only one time.
        request_id = get_request_header_value(request, MOCK_REQUEST_ID_HEADER)
        if request_id is None:
            raise ValueError(
                f"{parsed_path.path} needs the {MOCK_REQUEST_ID_HEADER} header to count attempts")
        attempts_key = (request_id, start_range)
        attempts = HEDGING_ATTEMPTS.get(attempts_key, 0) + 1
        HEDGING_ATTEMPTS[attempts_key] = attempts
        slow_attempts = 2 if parsed_path.path.endswith("_twice") else 1

        if start_range == 65536 and attempts <= slow_attempts:
            response_config = ResponseConfig("/get_object_hedging_slow_part", request=request)
        else:
            response_config = ResponseConfig("/get_object_pause_normal_part", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path == "/get_object_opaque_etag":
        # 256 KiB object whose ETag is an opaque identifier that does not follow the
        # S3 "<md5>-<num_parts>" format. Used to verify auto-ranged GET still works
        # when the part count cannot be parsed.
        response_config = ResponseConfig(parsed_path.path, request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path == "/get_object_error_part_3":
        # Same 256 KiB object, but part 3 (offset 131072) fails with 403 after a short
        # delay (long enough for parts 1 and 2 to be delivered first).
        if start_range == 131072:
            return ResponseConfig("/get_object_error_part", request=request)
        response_config = ResponseConfig("/get_object_pause_normal_part", request=request)
        response_config.generate_body_size = data_length
        return response_config

    if parsed_path.path == "/get_object_default_no_checksum":
        # 64 KiB object of repeated 'a' returned whole by a plain GET, with no checksum header of any
        # kind. A default meta request sends no Range header, so the body size is pinned here rather
        # than derived from one, and there is no HEAD response to serve: a download that tried to
        # discover a checksum instead of using the caller's would fail outright.
        response_config = ResponseConfig(parsed_path.path, request=request)
        response_config.generate_body_size = 65536
        return response_config

    response_config.generate_body_size = data_length
    return response_config


def handle_list_parts(parsed_path):
    if parsed_path.path == "/multiple_list_parts":
        if parsed_path.query.find("part-number-marker") != -1:
            return ResponseConfig("/multiple_list_parts_2")
        else:
            return ResponseConfig("/multiple_list_parts_1")
    return ResponseConfig(parsed_path.path)


def handle_upload_part(request, parsed_path):
    if parsed_path.path == "/upload_part_error_part_3":
        # Multipart upload where part 3 fails with 403 after a short delay
        # (long enough for the other parts to complete first).
        query = parse_qs(parsed_path.query)
        part_number = query.get("partNumber", ["0"])[0]
        if part_number == "3":
            return ResponseConfig("/upload_part_error", request=request)
        return ResponseConfig("/default", request=request)
    if parsed_path.path in ("/upload_part_hedging_slow_part", "/upload_part_hedging_slow_part_twice"):
        # Multipart upload where part 2 answers its first attempt late, so that the client hedges it. The "_twice"
        # route also answers the second attempt late, to show that the client hedges a part only one time.
        request_id = get_request_header_value(request, MOCK_REQUEST_ID_HEADER)
        if request_id is None:
            raise ValueError(
                f"{parsed_path.path} needs the {MOCK_REQUEST_ID_HEADER} header to count attempts")
        query = parse_qs(parsed_path.query)
        part_number = query.get("partNumber", ["0"])[0]
        attempts_key = (request_id, "partNumber", part_number)
        attempts = HEDGING_ATTEMPTS.get(attempts_key, 0) + 1
        HEDGING_ATTEMPTS[attempts_key] = attempts
        slow_attempts = 2 if parsed_path.path.endswith("_twice") else 1
        if part_number == "2" and attempts <= slow_attempts:
            return ResponseConfig("/upload_part_hedging_slow_part", request=request)
        return ResponseConfig("/default", request=request)
    if parsed_path.path in ("/put_object_hedging_slow_put", "/put_object_hedging_slow_put_twice"):
        # Upload with one PutObject request that answers its first attempt late, so that the client hedges it. The
        # "_twice" route also answers the second attempt late, to show that the client hedges a request only one time.
        request_id = get_request_header_value(request, MOCK_REQUEST_ID_HEADER)
        if request_id is None:
            raise ValueError(
                f"{parsed_path.path} needs the {MOCK_REQUEST_ID_HEADER} header to count attempts")
        attempts_key = (request_id, "put_object")
        attempts = HEDGING_ATTEMPTS.get(attempts_key, 0) + 1
        HEDGING_ATTEMPTS[attempts_key] = attempts
        slow_attempts = 2 if parsed_path.path.endswith("_twice") else 1
        if attempts <= slow_attempts:
            return ResponseConfig("/upload_part_hedging_slow_part", request=request)
        return ResponseConfig("/default", request=request)
    return ResponseConfig(parsed_path.path, request=request)


async def handle_mock_s3_request(wrapper, request):
    parsed_path = urlparse(request.target.decode("ascii"))
    method = request.method.decode("utf-8")
    response_config = None

    if method == "POST":
        if parsed_path.query == "uploads":
            # POST /{Key+}?uploads HTTP/1.1 -- Create MPU
            request_type = S3Opts.CreateMultipartUpload
        else:
            # POST /Key+?uploadId=UploadId HTTP/1.1 -- Complete MPU
            request_type = S3Opts.CompleteMultipartUpload
    elif method == "PUT":
        request_type = S3Opts.UploadPart
        response_config = handle_upload_part(request, parsed_path)
    elif method == "DELETE":
        request_type = S3Opts.AbortMultipartUpload
    elif method == "GET" or method == "HEAD":
        if parsed_path.query.find("uploadId") != -1:
            # GET /Key+?max-parts=MaxParts&part-number-marker=PartNumberMarker&uploadId=UploadId HTTP/1.1 -- List Parts
            request_type = S3Opts.ListParts
            response_config = handle_list_parts(parsed_path)
        elif parsed_path.query.find("session") != -1:
            request_type = S3Opts.CreateSession
        else:
            request_type = S3Opts.GetObject
            response_config = handle_get_object(
                wrapper, request, parsed_path, head_request=method == "HEAD")
    else:
        # TODO: support more type.
        wrapper.info("unsupported request:", request)
        request_type = S3Opts.CreateMultipartUpload

    if response_config is None:
        response_config = ResponseConfig(parsed_path.path, request=request)

    if not response_config.should_skip_wait:
        while True:
            event = await wrapper.next_event()
            if type(event) is h11.EndOfMessage:
                break
            assert type(event) is h11.Data
    else:
        print("Skipping waiting for request body")

    response = response_config.resolve_response(
        wrapper, request_type, head_request=method == "HEAD")
    await send_response(wrapper, response)


################################################################
# Run the server
################################################################

async def serve(port):
    print("listening on http://localhost:{}".format(port))
    try:
        await trio.serve_tcp(http_serve, port)
    except KeyboardInterrupt:
        print("KeyboardInterrupt - shutting down")

if __name__ == "__main__":
    trio.run(serve, 8080)
